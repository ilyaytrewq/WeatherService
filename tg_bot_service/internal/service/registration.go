package service

import (
	"context"
	"time"

	"github.com/pkg/errors"

	"github.com/ilyaytrewq/tg_bot_service/internal/domain"
	"github.com/ilyaytrewq/tg_bot_service/internal/repo"
)

type RegistrationService struct {
	repo repo.UserRepository
	now  func() time.Time
}

func NewRegistrationService(r repo.UserRepository) (*RegistrationService, error) {
	return &RegistrationService{
		repo: r,
		now:  time.Now,
	}, nil
}

func (s *RegistrationService) RegisterStart(ctx context.Context, tgUserID, chatID int64, username string) (domain.User, bool, error) {
	existing, ok, err := s.repo.GetByID(ctx, tgUserID)
	if err != nil {
		return domain.User{}, false, errors.Wrap(err, "failed to get existing user")
	}
	if ok {
		if existing.ChatID != chatID || existing.Username != username {
			existing.ChatID = chatID
			existing.Username = username
			if err := s.repo.Upsert(ctx, existing); err != nil {
				return domain.User{}, false, errors.Wrap(err, "failed to update existing user")
			}
		}
		return existing, false, nil
	}

	u := domain.User{
		TelegramUserID: tgUserID,
		ChatID:         chatID,
		Username:       username,
		RegisteredAt:   s.now(),
	}
	if err := s.repo.Upsert(ctx, u); err != nil {
		return domain.User{}, false, errors.Wrap(err, "failed to insert new user")
	}
	return u, true, nil
}
