package config

import (
	"github.com/caarlos0/env/v11"
	"github.com/pkg/errors"
)

type WeatherConfig struct {
	Url        string `env:"WEATHER_URL,required"`
	Port       int    `env:"WEATHER_PORT,required"`
	GetUser    string `env:"WEATHER_GET_USER_URL,required"`
	CreateUser string `env:"WEATHER_CREATE_USER_URL,required"`
	UpdateUser string `env:"WEATHER_UPDATE_USER_URL,required"`
	DeleteUser string `env:"WEATHER_DELETE_USER_URL,required"`
}

func WeatherConfigFromENV() (WeatherConfig, error) {
	config, err := env.ParseAs[WeatherConfig]()
	if err != nil {
		return WeatherConfig{}, errors.Wrapf(err, "failed to parse env vars")
	}
	return config, nil
}
