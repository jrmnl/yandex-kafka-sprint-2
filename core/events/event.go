package events

import "time"

type EventAction int

const (
	Add EventAction = iota
	Remove
)

type BlockedWord struct {
	Word   string
	Action EventAction
}

type BlockedUserEvent struct {
	User        string
	UserToBlock string
	Action      EventAction
}

type MessageEvent struct {
	UserId      string    `json:"user_id"`
	RecipientId string    `json:"recipient_id"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`
}
