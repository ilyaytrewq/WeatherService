package usecases

import (
	"context"
	"errors"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
)

var (
	ErrUserExist    = errors.New("user already exists")
	ErrUserNotFound = errors.New("user not found")
)

type UserStore interface {
	GetByEmail(ctx context.Context, email string) (*User, error)
	Create(ctx context.Context, user User) error
	UpdateCities(ctx context.Context, email string, cities []string) error
	DeleteByEmail(ctx context.Context, email string) error
	ListUsers(ctx context.Context) ([]User, error)
}

type CityStore interface {
	AddCities(ctx context.Context, cities []string) ([]string, error)
	GetCity(ctx context.Context, name string) (domain.City, bool)
}

type WeatherForecastProvider interface {
	GetForecast(ctx context.Context, city domain.City) ([]domain.ForecastEntry, error)
}

type EmailPublisher interface {
	Publish(ctx context.Context, task EmailTask) error
}

type PasswordHasher interface {
	Hash(password string) (string, error)
	Compare(hash, password string) error
}

type Logger interface {
	Printf(format string, args ...any)
}
