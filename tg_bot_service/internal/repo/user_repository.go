package repo

import (
	"context"

	"errors"

	"github.com/ilyaytrewq/tg_bot_service/internal/domain"
)

var (
	ErrUserNotFound = errors.New("user not found")
)

type UserRepository interface {
	Upsert(ctx context.Context, u domain.User) error
	GetByID(ctx context.Context, tgUserID int64) (domain.User, bool, error)
}
