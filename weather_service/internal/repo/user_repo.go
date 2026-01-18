package repo

import (
	"context"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
)

type UserRepo interface {
	GetByTgId(ctx context.Context, id domain.TgUserId) (*domain.User, error)
	GetByEmail(ctx context.Context, email *domain.Email) (*domain.User, error)
	UpsertUser(ctx context.Context, user *domain.User) (*domain.User, error)
	DeleteUserByTgId(ctx context.Context, id domain.TgUserId) error
	DeleteUserByEmail(ctx context.Context, email *domain.Email) error
}
