package open_weather

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/config"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
)

type listForecastAPIResp struct {
	Cnt  int                    `json:"cnt"`
	List []domain.ForecastEntry `json:"list"`
	City struct {
		Name string `json:"name"`
	}
}

type OpenWeatherClient struct {
	apiKey            string
	coordinatesApiURL string
	weatherApiURL     string
	forecastApiURL    string
	client            *http.Client
}

func NewOpenWeatherClient(config config.OpenWeatherConfig) *OpenWeatherClient {
	return &OpenWeatherClient{
		apiKey:            config.ApiKey,
		coordinatesApiURL: config.CoordinatesApiURL,
		weatherApiURL:     config.WeatherApiURL,
		forecastApiURL:    config.ForecastApiURL,
		client: &http.Client{
			Timeout: time.Second * 10,
		},
	}
}

func (cl *OpenWeatherClient) GetCoordinates(ctx context.Context, cityName string) (domain.City, error) {
	reqUrl := cl.coordinatesApiURL

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqUrl, nil)
	if err != nil {
		return domain.City{}, errors.Wrap(err, "failed to create NewRequestWithContext")
	}

	q := req.URL.Query()
	q.Add("q", cityName)
	q.Add("limit", "1")
	q.Add("appid", cl.apiKey)
	req.URL.RawQuery = q.Encode()

	resp, err := cl.client.Do(req)
	if err != nil {
		return domain.City{}, errors.Wrap(err, "error getting coordinates")
	}

	defer func() {
		if err := resp.Body.Close(); err != nil {
			log.Error().Err(err).Msg("failed to close response body")
		}
	}()

	if resp.StatusCode != http.StatusOK {
		return domain.City{}, errors.New("getCoordinates: non-200 response from API")
	}

	var cities []domain.City
	if err := json.NewDecoder(resp.Body).Decode(&cities); err != nil {
		return domain.City{}, errors.Wrap(err, "getCoordinates: decode error")
	}

	if len(cities) == 0 {
		return domain.City{}, errors.New(fmt.Sprintf("getCoordinates: no results for city %s", cityName))
	}

	return cities[0], nil
}

func (cl *OpenWeatherClient) GetWeather(ctx context.Context, city domain.City) (domain.CurrentWeather, error) {
	reqUrl := cl.weatherApiURL

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqUrl, nil)
	if err != nil {
		return domain.CurrentWeather{}, errors.Wrap(err, "failed to create NewRequestWithContext")
	}

	q := req.URL.Query()
	q.Add("lat", fmt.Sprintf("%f", city.Lat))
	q.Add("lon", fmt.Sprintf("%f", city.Lon))
	q.Add("appid", cl.apiKey)
	q.Add("units", "metric")
	req.URL.RawQuery = q.Encode()

	resp, err := cl.client.Do(req)
	if err != nil {
		return domain.CurrentWeather{}, errors.Wrap(err, "error getting weather")
	}

	defer func() {
		if err := resp.Body.Close(); err != nil {
			log.Error().Err(err).Msg("failed to close response body")
		}
	}()

	if resp.StatusCode != http.StatusOK {
		return domain.CurrentWeather{}, errors.New("getWeather: non-200 response from API")
	}

	var weatherResp domain.CurrentWeather
	if err := json.NewDecoder(resp.Body).Decode(&weatherResp); err != nil {
		return domain.CurrentWeather{}, errors.Wrap(err, "getWeather: decode error")
	}

	return weatherResp, nil
}

func (cl *OpenWeatherClient) GetWeatherForecast(ctx context.Context, city domain.City) ([]domain.ForecastEntry, error) {
	reqUrl := cl.forecastApiURL

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqUrl, nil)
	if err != nil {
		return []domain.ForecastEntry{}, errors.Wrap(err, "failed to create NewRequestWithContext")
	}

	q := req.URL.Query()
	q.Add("lat", fmt.Sprintf("%f", city.Lat))
	q.Add("lon", fmt.Sprintf("%f", city.Lon))
	q.Add("appid", cl.apiKey)
	q.Add("units", "metric")
	req.URL.RawQuery = q.Encode()

	resp, err := cl.client.Do(req)
	if err != nil {
		return []domain.ForecastEntry{}, errors.Wrap(err, "error getting weather forecast")
	}

	defer func() {
		if err := resp.Body.Close(); err != nil {
			log.Error().Err(err).Msg("failed to close response body")
		}
	}()

	if resp.StatusCode != http.StatusOK {
		return []domain.ForecastEntry{}, errors.New("getWeatherForecast: non-200 response from API")
	}

	var forecastResp listForecastAPIResp
	if err := json.NewDecoder(resp.Body).Decode(&forecastResp); err != nil {
		return []domain.ForecastEntry{}, errors.Wrap(err, "getWeatherForecast: decode error")
	}

	if forecastResp.Cnt == 0 || len(forecastResp.List) == 0 {
		return []domain.ForecastEntry{}, errors.New("getWeatherForecast: empty forecast data")
	}

	limit := 24
	if len(forecastResp.List) < limit {
		limit = len(forecastResp.List)
	}
	return forecastResp.List[:limit], nil
}

func (cl *OpenWeatherClient) GetForecast(ctx context.Context, city domain.City) ([]domain.ForecastEntry, error) {
	return cl.GetWeatherForecast(ctx, city)
}
