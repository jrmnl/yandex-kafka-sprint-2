package main

import (
	"context"
	"log"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"time"

	"github.com/IBM/sarama"
	"github.com/gin-gonic/gin"
	"github.com/jrmnl/yandex-kafka-sprint-2/api"
	"github.com/jrmnl/yandex-kafka-sprint-2/core"
	"github.com/lovoo/goka"
	middleware "github.com/oapi-codegen/gin-middleware"
	"github.com/swaggest/swgui/v5emb"
	"golang.org/x/sync/errgroup"
)

func NewGinServer(handler api.ServerInterface, port string) *http.Server {
	swagger, err := api.GetSwagger()
	if err != nil {
		log.Fatalln("Ошибка получения сваггера")
	}

	swUi := v5emb.New(
		"Yandex2",
		"/openapi.yaml",
		"/api/docs/",
	)

	// This is how you set up a basic gin router
	r := gin.Default()

	apiGroup := r.Group("/api/docs/")
	{
		apiGroup.Any("/*any", gin.WrapH(swUi))
	}
	r.StaticFile("/openapi.yaml", "api/openapi.yaml")
	r.Use(middleware.OapiRequestValidator(swagger))

	api.RegisterHandlers(r, handler)

	s := &http.Server{
		Handler: r,
		Addr:    net.JoinHostPort("0.0.0.0", port),
	}
	return s
}

func runProcessors(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)

	runProcessor := func(fun func() (*goka.Processor, error)) {
		g.Go(func() error {
			p, err := fun()
			if err != nil {
				return err
			}
			return p.Run(ctx)
		})
	}

	runProcessor(core.GetBlockedWordsProcessor)
	runProcessor(core.GetBlockedUsersProcessor)
	runProcessor(core.GetMessageFiltrationProcessor)

	err := g.Wait()
	return err
}

func main() {
	log.Println("Запущено")
	ctx, _ := signal.NotifyContext(context.Background(), os.Interrupt)

	log.Println("Ожидаем создание топиков")
	WaitTopics(ctx)
	log.Println("Ожидание топиков завершено")

	g, ctx := errgroup.WithContext(ctx)

	cfg := goka.DefaultConfig()
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	goka.ReplaceGlobalConfig(cfg)

	wEmitter, err := core.GetBlockedWordsEmitter()
	if err != nil {
		log.Fatalf("Ошибка получения эммитера слов %v\n", err)
	}

	wView, err := core.GetBlockedWordsView()
	if err != nil {
		log.Fatalf("Ошибка получения представления слов %v\n", err)
	}

	uEmitter, err := core.GetBlockedUsersEmitter()
	if err != nil {
		log.Fatalf("Ошибка получения эммитера пользователей %v\n", err)
	}

	uView, err := core.GetBlockedUsersView()
	if err != nil {
		log.Fatalf("Ошибка получения представления пользователей %v\n", err)
	}

	mEmmiter, err := core.GetMessageEmitter()
	if err != nil {
		log.Fatalf("Ошибка получения эмиттера сообщений %v\n", err)
	}

	g.Go(func() error {
		return runProcessors(ctx)
	})

	g.Go(func() error {
		return wView.Run(ctx)
	})

	g.Go(func() error {
		return uView.Run(ctx)
	})

	handler := core.NewApiHandler(
		core.NewWordsService(wView, wEmitter),
		core.NewUsersService(uView, uEmitter),
		mEmmiter)
	server := NewGinServer(handler, "8099")
	go server.ListenAndServe()

	log.Println("Ожидаем завершения")
	<-ctx.Done()
	err = g.Wait()
	if err != nil {
		log.Fatalf("Ошибка %v\n", err)
	}
	log.Println("Завершено")
}

// Ждет создание топика в кафке
func WaitTopics(ctx context.Context) {
	for {
		time.Sleep(2 * time.Second)
		select {
		case <-ctx.Done():
			return
		default:
			admin, err := sarama.NewClusterAdmin(core.Brokers, sarama.NewConfig())
			if err != nil {
				log.Printf("ошибка создания админ клиента: %v", err)
				continue
			}
			defer admin.Close()

			topics, err := admin.ListTopics()
			if err != nil {
				log.Printf("ошибка при получении топиков: %v", err)
			} else {
				log.Printf("получены топики: %v", topics)
				expectedTopics := []string{
					"messages",
					"filtered_messages",
					"blocked_users",
					"blocked_users-group-table",
					"blocked_words",
					"blocked_words-group-table",
				}
				keys := slices.Collect(maps.Keys(topics))

				allExists := true
				for _, t := range expectedTopics {
					if !slices.Contains(keys, t) {
						log.Printf("топик %s еще не создан", t)
						allExists = false
						break
					}
				}

				if allExists {
					return
				}
			}
		}
	}
}
