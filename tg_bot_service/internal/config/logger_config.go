package config

import (
	"github.com/caarlos0/env/v11"
	"github.com/pkg/errors"
)

type LoggerConfig struct {
	LogLevel string `env:"log_level"`
}

func LoggerConfigFromEnv() (LoggerConfig, error) {
	cfg, err := env.ParseAs[LoggerConfig]()
	if err != nil {
		return LoggerConfig{}, errors.Wrapf(err, "parse logger config")
	}

	return cfg, nil
}
