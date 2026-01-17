package service

import (
	"context"
	"fmt"

	"github.com/pkg/errors"

	"github.com/ilyaytrewq/tg_bot_service/internal/repo"
	"github.com/ilyaytrewq/tg_bot_service/internal/telegram"
)

var ErrUserNotRegistered = fmt.Errorf("user not registered")

type MessagingService struct {
	repo   repo.UserRepository
	sender telegram.Sender
}

func NewMessagingService(r repo.UserRepository, s telegram.Sender) (*MessagingService, error) {
	return &MessagingService{
		repo:   r,
		sender: s,
	}, nil
}

func (s *MessagingService) SendToUser(ctx context.Context, tgUserID int64, text string) error {
	u, ok, err := s.repo.GetByID(ctx, tgUserID)
	if err != nil {
		return errors.Wrap(err, "failed to get by telegram user")
	}
	if !ok {
		return ErrUserNotRegistered
	}
	if err := s.sender.SendText(ctx, u.ChatID, text); err != nil {
		return errors.Wrap(err, "failed to send message")
	}
	return nil
}
