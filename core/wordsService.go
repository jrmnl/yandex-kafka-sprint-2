package core

import (
	"errors"

	"github.com/jrmnl/yandex-kafka-sprint-2/core/events"
	"github.com/lovoo/goka"
)

const Words_key string = "all"

type WordsService struct {
	view    *goka.View
	emitter *goka.Emitter
}

func NewWordsService(view *goka.View, emitter *goka.Emitter) *WordsService {
	return &WordsService{view, emitter}
}

func (s *WordsService) CreateBlockedWord(word string) error {
	e := events.BlockedWord{
		Word:   word,
		Action: events.Add,
	}
	return s.emitter.EmitSync(Words_key, e)
}

func (s *WordsService) DeleteBlockedWord(word string) error {
	e := events.BlockedWord{
		Word:   word,
		Action: events.Remove,
	}
	return s.emitter.EmitSync(Words_key, e)
}

func (s *WordsService) ListBlockedWord() ([]string, error) {
	v, err := s.view.Get(Words_key)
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
