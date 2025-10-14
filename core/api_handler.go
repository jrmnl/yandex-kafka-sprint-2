package core

import (
	"fmt"
	"net/http"
	"sort"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jrmnl/yandex-kafka-sprint-2/core/events"
	"github.com/lovoo/goka"
)

type ApiHandler struct {
	words     *WordsService
	users     *UsersService
	messaging *goka.Emitter
}

func NewApiHandler(wordsService *WordsService, users *UsersService, messaging *goka.Emitter) *ApiHandler {
	return &ApiHandler{
		words:     wordsService,
		users:     users,
		messaging: messaging,
	}
}

// (POST /messages/{fromUser}/to/{toUser})
func (h *ApiHandler) WriteMessage(c *gin.Context, fromUser string, toUser string) {
	var message string
	if err := c.ShouldBindPlain(&message); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err})
		return
	}

	a := []string{fromUser, toUser}
	sort.Strings(a)
	key := fmt.Sprintf("%s-%s", a[0], a[1])
	err := h.messaging.EmitSync(key, events.MessageEvent{
		UserId:      fromUser,
		RecipientId: toUser,
		Message:     message,
		Timestamp:   time.Now(),
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err})
		return
	}
	c.Status(http.StatusOK)
}

// (POST /blocked-words)
func (h *ApiHandler) CreateBlockedWord(c *gin.Context) {
	var req string
	if err := c.ShouldBindPlain(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err})
		return
	}

	err := h.words.CreateBlockedWord(req)

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err})
		return
	}
	c.Status(http.StatusOK)
}

// (DELETE /blocked-words/{word})
func (h *ApiHandler) DeleteBlockedWord(c *gin.Context, word string) {
	err := h.words.DeleteBlockedWord(word)

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err})
		return
	}

	c.Status(http.StatusOK)
}

// (GET /blocked-words)
func (h *ApiHandler) ListBlockedWords(c *gin.Context) {
	words, err := h.words.ListBlockedWord()

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err})
		return
	}

	c.JSON(http.StatusOK, nonNil(words))
}

// (GET /users/{userId}/blocked)
func (h *ApiHandler) ListBlockedUsers(c *gin.Context, userId string) {
	users, err := h.users.ListBlockedUsers(userId)

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err})
		return
	}

	c.JSON(http.StatusOK, nonNil(users))

}

// (POST /users/{userId}/blocked)
func (h *ApiHandler) BlockUser(c *gin.Context, userId string) {
	var req string
	if err := c.ShouldBindPlain(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err})
		return
	}

	err := h.users.BlockUser(userId, req)

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err})
		return
	}
	c.Status(http.StatusOK)
}

// (DELETE /users/{userId}/blocked/{userToUnblock})
func (h *ApiHandler) UnblockUser(c *gin.Context, userId string, userToUnblock string) {
	err := h.users.UnblockUser(userId, userToUnblock)

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err})
		return
	}

	c.Status(http.StatusOK)
}

func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
