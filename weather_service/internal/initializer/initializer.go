package initializer

import (
	"context"

	"github.com/avito-tech/go-transaction-manager/drivers/pgxv5/v2"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/config"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/migrations"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/pkg/open_weather"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/pkg/rabbit"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/repo"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/repo/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
)

type Initializer struct {
	postgresConfig config.PostgresConfig
	weatherConfig  config.OpenWeatherConfig

	postgresPool *pgxpool.Pool

	RabbitClient  *rabbit.RabbitClient
	WeatherClient *open_weather.OpenWeatherClient

	UserRepo repo.UserRepo
}

func NewInitializer(postgresConfig config.PostgresConfig, weatherConfig config.OpenWeatherConfig) *Initializer {
	return &Initializer{
		postgresConfig: postgresConfig,
		weatherConfig:  weatherConfig,
		postgresPool:   nil,
	}
}

func (initializer *Initializer) Init(ctx context.Context) error {
	pgpool, err := initializer.initPostgres(ctx)
	if err != nil {
		return errors.Wrap(err, "failed to initialize postgres connection")
	}
	initializer.postgresPool = pgpool

	if err = migrations.Migration(ctx, initializer.postgresPool); err != nil {
		return errors.Wrap(err, "failed to initialize migrations")
	}

	initializer.UserRepo = postgres.NewPostgresRepo(pgpool, pgxv5.DefaultCtxGetter)

	rabbitClient, err := initializer.initRabbit(ctx)
	if err != nil {
		return errors.Wrap(err, "failed to initialize rabbit connection")
	}
	initializer.RabbitClient = rabbitClient

	weatherClient, err := initializer.initOpenWeather(ctx)
	if err != nil {
		return errors.Wrap(err, "failed to initialize weather connection")
	}
	initializer.WeatherClient = weatherClient

	return nil
}

func (initializer *Initializer) Run() error {

}

func (initializer *Initializer) initPostgres(ctx context.Context) (*pgxpool.Pool, error) {
	c, err := pgxpool.ParseConfig(initializer.postgresConfig.ConnectionString())
	if err != nil {
		return nil, errors.Wrap(err, "Parse DatabaseURL failed")
	}

	pool, err := pgxpool.NewWithConfig(ctx, c)
	if err != nil {
		return nil, errors.Wrap(err, "Create pool failed")
	}

	err = pool.Ping(ctx)
	if err != nil {
		pool.Close()
		return nil, errors.Wrap(err, "Ping pool failed")
	}

	return pool, nil
}

func (initializer *Initializer) initRabbit(ctx context.Context) (*rabbit.RabbitClient, error) {
	return rabbit.NewRabbitClient(), nil
}

func (initializer *Initializer) initOpenWeather(ctx context.Context) (*open_weather.OpenWeatherClient, error) {
	return open_weather.NewOpenWeatherClient(initializer.weatherConfig), nil
}

func (initializer *Initializer) initRepo(ctx context.Context) error {
	initializer
}
