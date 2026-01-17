package config

import (
	"github.com/caarlos0/env/v11"
	"github.com/pkg/errors"
)

type BotConfig struct {
	BotToken string `env:"BOT_TOKEN,required"`
	HTTPAddr string `env:"HTTP_ADDR,required"`
}

func BotConfigFromENV() (BotConfig, error) {
	config, err := env.ParseAs[BotConfig]()
	if err != nil {
		return config, errors.Wrap(err, "parse config")
	}

	return config, nil
}
