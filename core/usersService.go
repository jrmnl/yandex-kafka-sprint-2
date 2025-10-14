package core

import (
	"errors"

	"github.com/jrmnl/yandex-kafka-sprint-2/core/events"
	"github.com/lovoo/goka"
)

type UsersService struct {
	view    *goka.View
	emitter *goka.Emitter
}

func NewUsersService(view *goka.View, emitter *goka.Emitter) *UsersService {
	return &UsersService{view, emitter}
}

func (s *UsersService) BlockUser(user string, userToBlock string) error {
	e := events.BlockedUserEvent{
		User:        user,
		UserToBlock: userToBlock,
		Action:      events.Add,
	}
	return s.emitter.EmitSync(user, e)
}

func (s *UsersService) UnblockUser(user string, userToUnblock string) error {
	e := events.BlockedUserEvent{
		User:        user,
		UserToBlock: userToUnblock,
		Action:      events.Remove,
	}
	return s.emitter.EmitSync(user, e)
}

func (s *UsersService) ListBlockedUsers(user string) ([]string, error) {
	v, err := s.view.Get(user)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, nil
	}

	list, ok := v.([]string)
	if !ok {
		return nil, errors.New("неправильный формат хранения данных в таблице")
	}

	return list, nil
}
