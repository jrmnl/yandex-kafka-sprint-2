package core

import (
	"encoding/json"
	"log"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jrmnl/yandex-kafka-sprint-2/core/events"
	"github.com/lovoo/goka"
	"github.com/lovoo/goka/storage"
	"github.com/syndtr/goleveldb/leveldb/opt"
)

var (
	Brokers = []string{"kafka-1:9094", "kafka-2:9094", "kafka-3:9094"}

	blockedUsersGroup       = goka.Group("blocked_users-group")
	blockedUsersStream      = goka.Stream("blocked_users")
	blockedUsersStreamCodec = new(JsonCodec[events.BlockedUserEvent])
	blockedUsersTable       = goka.Table(string(blockedUsersGroup) + "-table")
	blockedUsersTableCodec  = new(JsonCodec[[]string])

	blockedWordsGroup       = goka.Group("blocked_words-group")
	blockedWordsStream      = goka.Stream("blocked_words")
	blockedWordsStreamCodec = new(JsonCodec[events.BlockedWord])
	blockedWordsTable       = goka.Table(string(blockedWordsGroup) + "-table")
	blockedWordsTableCodec  = new(JsonCodec[[]string])

	filterMessagesGroup         = goka.Group("filter_messages-group")
	messagesStream              = goka.Stream("messages")
	messagesStreamCodec         = new(JsonCodec[events.MessageEvent])
	filteredMessagesStream      = goka.Stream("filtered_messages")
	filteredMessagesStreamCodec = messagesStreamCodec
)

func GetMessageEmitter() (*goka.Emitter, error) {
	return goka.NewEmitter(Brokers, messagesStream, messagesStreamCodec)
}

func GetBlockedWordsEmitter() (*goka.Emitter, error) {
	return goka.NewEmitter(Brokers, blockedWordsStream, blockedWordsStreamCodec)
}

func GetBlockedWordsView() (*goka.View, error) {
	opts := &opt.Options{
		BlockCacheCapacity: opt.MiB * 30,
		WriteBuffer:        opt.MiB * 10,
	}
	path := "/tmp/goka/view/words"
	builder := storage.BuilderWithOptions(path, opts)
	return goka.NewView(Brokers, blockedWordsTable, blockedWordsTableCodec, goka.WithViewStorageBuilder(builder))
}

func GetBlockedUsersEmitter() (*goka.Emitter, error) {
	return goka.NewEmitter(Brokers, blockedUsersStream, blockedUsersStreamCodec)
}

func GetBlockedUsersView() (*goka.View, error) {
	opts := &opt.Options{
		BlockCacheCapacity: opt.MiB * 30,
		WriteBuffer:        opt.MiB * 10,
	}
	path := "/tmp/goka/view/users"
	builder := storage.BuilderWithOptions(path, opts)
	return goka.NewView(Brokers, blockedUsersTable, blockedUsersTableCodec, goka.WithViewStorageBuilder(builder))
}

func GetMessageFiltrationProcessor() (*goka.Processor, error) {
	g := goka.DefineGroup(filterMessagesGroup,
		goka.Lookup(blockedWordsTable, blockedWordsTableCodec),
		goka.Lookup(blockedUsersTable, blockedUsersTableCodec),
		goka.Output(filteredMessagesStream, filteredMessagesStreamCodec),
		goka.Input(messagesStream, messagesStreamCodec, func(ctx goka.Context, msg any) {
			if message, ok := msg.(events.MessageEvent); ok {
				users := ctx.Lookup(blockedUsersTable, message.RecipientId)

				if blocked, ok := users.([]string); ok {
					if slices.Contains(blocked, message.UserId) {
						log.Printf(
							"Сообщение от пользователя %s пользователю %s заблокировано",
							message.UserId,
							message.RecipientId)
						return
					}
				}

				words := ctx.Lookup(blockedWordsTable, Words_key)
				if fWords, ok := words.([]string); ok {
					message.Message = maskForbiddenWords(message.Message, fWords)
				}

				ctx.Emit(filteredMessagesStream, ctx.Key(), message)
			}
		}),
	)

	return goka.NewProcessor(Brokers, g)
}

func GetBlockedUsersProcessor() (*goka.Processor, error) {
	g := goka.DefineGroup(blockedUsersGroup,
		goka.Persist(blockedUsersTableCodec),
		goka.Input(blockedUsersStream, blockedUsersStreamCodec, func(ctx goka.Context, msg any) {
			if event, ok := msg.(events.BlockedUserEvent); ok {
				var blocked []string
				if currentlyBlocked, ok := ctx.Value().([]string); ok {
					blocked = currentlyBlocked
				} else {
					blocked = make([]string, 0)
				}

				switch event.Action {
				case events.Add:
					if !slices.Contains(blocked, event.UserToBlock) {
						blocked = append(blocked, event.UserToBlock)
						ctx.SetValue(blocked)
					}
				case events.Remove:
					for i, id := range blocked {
						if id == event.UserToBlock {
							blocked = slices.Delete(blocked, i, i+1)
							ctx.SetValue(blocked)
							break
						}
					}
				}
			}
		}),
	)

	return goka.NewProcessor(Brokers, g)
}

func GetBlockedWordsProcessor() (*goka.Processor, error) {
	g := goka.DefineGroup(blockedWordsGroup,
		goka.Persist(blockedWordsTableCodec),
		goka.Input(blockedWordsStream, blockedWordsStreamCodec, func(ctx goka.Context, msg any) {
			if event, ok := msg.(events.BlockedWord); ok {
				var blocked []string
				if currentlyBlocked, ok := ctx.Value().([]string); ok {
					blocked = currentlyBlocked
				} else {
					blocked = make([]string, 0)
				}

				switch event.Action {
				case events.Add:
					if !slices.Contains(blocked, event.Word) {
						blocked = append(blocked, event.Word)
						ctx.SetValue(blocked)
					}
				case events.Remove:
					for i, id := range blocked {
						if id == event.Word {
							blocked = slices.Delete(blocked, i, i+1)
							ctx.SetValue(blocked)
							break
						}
					}
				}
			}
		}),
	)

	return goka.NewProcessor(Brokers, g)
}

func maskForbiddenWords(text string, forbidden []string) string {
	masked := text
	for _, word := range forbidden {
		mask := strings.Repeat("*", utf8.RuneCountInString(word))
		masked = strings.ReplaceAll(masked, word, mask)
	}
	return masked
}

type JsonCodec[T any] struct{}

func (JsonCodec[T]) Encode(value any) ([]byte, error) {
	return json.Marshal(value)
}

func (JsonCodec[T]) Decode(data []byte) (any, error) {
	var result T
	err := json.Unmarshal(data, &result)
	return result, err
}
