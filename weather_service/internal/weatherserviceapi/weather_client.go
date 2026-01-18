package weatherserviceapi

import (
	"sync"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/config"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/pkg/open_weather"
)

var (
	weatherClient   *open_weather.OpenWeatherClient
	weatherClientMu sync.Mutex
)

func SetWeatherClient(client *open_weather.OpenWeatherClient) {
	weatherClientMu.Lock()
	defer weatherClientMu.Unlock()
	weatherClient = client
}

func getWeatherClient() (*open_weather.OpenWeatherClient, error) {
	weatherClientMu.Lock()
	defer weatherClientMu.Unlock()

	if weatherClient != nil {
		return weatherClient, nil
	}

	cfg, err := config.GetOpenWeatherConfigFromENV()
	if err != nil {
		return nil, err
	}

	weatherClient = open_weather.NewOpenWeatherClient(cfg)
	return weatherClient, nil
}
