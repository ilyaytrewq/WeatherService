package config

import (
	"github.com/caarlos0/env/v11"
	"github.com/pkg/errors"
)

type OpenWeatherConfig struct {
	WeatherApiURL     string `env:"WEATHER_API_URL,required"`
	CoordinatesApiURL string `env:"WEATHER_COORDINATES_URL,required"`
	ForecastApiURL    string `env:"WEATHER_FORECAST_URL,required"`
	ApiKey            string `env:"WEATHER_API_KEY,required"`
}

func GetOpenWeatherConfigFromENV() (OpenWeatherConfig, error) {
	config, err := env.ParseAs[OpenWeatherConfig]()
	if err != nil {
		return OpenWeatherConfig{}, errors.Wrap(err, "failed to parse config")
	}
	return config, nil
}
