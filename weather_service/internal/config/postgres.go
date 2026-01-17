package config

import (
	"fmt"

	"github.com/caarlos0/env/v11"
	"github.com/pkg/errors"
)

type PostgresConfig struct {
	Host     string `env:"DB_HOST,required"`
	Port     string `env:"DB_PORT,required"`
	User     string `env:"DB_USER,required"`
	Password string `env:"DB_PASSWORD,required"`
	Database string `env:"DB_NAME,required"`
}

func (c PostgresConfig) ConnectionString() string {
	return fmt.Sprintf("postgresql://%s:%s@%s:%s/%s\n", c.User, c.Password, c.Host, c.Port, c.Database)
}

func GetPostgresConfigFromENV() (PostgresConfig, error) {
	config, err := env.ParseAs[PostgresConfig]()
	if err != nil {
		return PostgresConfig{}, errors.Wrap(err, "failed to parse env")
	}

	return config, nil
}
