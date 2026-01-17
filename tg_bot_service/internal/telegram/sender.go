package telegram

import (
	"context"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/pkg/errors"
)

type Sender interface {
	SendText(ctx context.Context, chatID int64, text string) error
	Updates(ctx context.Context) (<-chan tgbotapi.Update, error)
}

type BotSender struct {
	bot *tgbotapi.BotAPI
}

func NewBotSender(token string) (*BotSender, error) {
	b, err := tgbotapi.NewBotAPI(token)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create new bot")
	}
	return &BotSender{bot: b}, nil
}

func (s *BotSender) SendText(ctx context.Context, chatID int64, text string) error {
	msg := tgbotapi.NewMessage(chatID, text)
	_, err := s.bot.Send(msg)
	if err != nil {
		return errors.Wrap(err, "failed to send message")
	}
	return nil
}

func (s *BotSender) Updates(ctx context.Context) (<-chan tgbotapi.Update, error) {
	u := tgbotapi.NewUpdate(0)
	u.Timeout = 30

	ch := s.bot.GetUpdatesChan(u)

	out := make(chan tgbotapi.Update)
	go func() {
		defer close(out)
		defer s.bot.StopReceivingUpdates()

		for {
			select {
			case <-ctx.Done():
				return
			case upd, ok := <-ch:
				if !ok {
					return
				}
				select {
				case out <- upd:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out, nil
}
