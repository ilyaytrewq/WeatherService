package open_weather

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/config"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/weatherserviceapi"
)

const (
	apiWeatherURL     = "https://pro.openweathermap.org/data/2.5/weather"
	apiCoordinatesURL = "http://api.openweathermap.org/geo/1.0/direct"
)

type weatherAPIResp struct {
	Dt   int64 `json:"dt"`
	Main struct {
		Temp      float32 `json:"temp"`
		FeelsLike float32 `json:"feels_like"`
		Pressure  int16   `json:"pressure"`
	} `json:"main"`
	Wind struct {
		Speed float32 `json:"speed"`
		Deg   int16   `json:"deg"`
	} `json:"wind"`
	City struct {
		Name string `json:"name"`
	}
}

type forecastAPIResp struct {
	Dt   int64 `json:"dt"`
	Main struct {
		Temp      float32 `json:"temp"`
		FeelsLike float32 `json:"feels_like"`
		Pressure  int16   `json:"pressure"`
	} `json:"main"`
	Wind struct {
		Speed float32 `json:"speed"`
	} `json:"wind"`
	Weather []struct {
		Description string `json:"description"`
	} `json:"weather"`
}

type listForecastAPIResp struct {
	Cnt  int               `json:"cnt"`
	List []forecastAPIResp `json:"list"`
	City struct {
		Name string `json:"name"`
	}
}

type OpenWeatherClient struct {
	apiKey            string
	coordinatesApiURL string
	weatherApiURL     string
	client            *http.Client
}

func NewOpenWeatherClient(config config.OpenWeatherConfig) *OpenWeatherClient {
	return &OpenWeatherClient{
		apiKey:            config.ApiKey,
		coordinatesApiURL: config.CoordinatesApiURL,
		weatherApiURL:     config.WeatherApiURL,
		client: &http.Client{
			Timeout: time.Second * 10,
		},
	}
}

func (cl *OpenWeatherClient) getCoordinates(ctx context.Context, cityName string) (weatherserviceapi.CityType, error) {
	reqUrl := cl.coordinatesApiURL

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqUrl, nil)
	if err != nil {
		return weatherserviceapi.CityType{}, errors.Wrap(err, "failed to create NewRequestWithContext")
	}

	q := req.URL.Query()
	q.Add("q", cityName)
	q.Add("limit", "1")
	q.Add("appid", cl.apiKey)
	req.URL.RawQuery = q.Encode()

	resp, err := cl.client.Do(req)
	if err != nil {
		return weatherserviceapi.CityType{}, errors.Wrap(err, "error getting coordinates")
	}

	defer func() {
		if err := resp.Body.Close(); err != nil {
			log.Error().Err(err).Msg("failed to close response body")
		}
	}()

	if resp.StatusCode != http.StatusOK {
		return weatherserviceapi.CityType{}, errors.New("getCoordinates: non-200 response from API")
	}

	var cities []weatherserviceapi.CityType
	if err := json.NewDecoder(resp.Body).Decode(&cities); err != nil {
		return weatherserviceapi.CityType{}, errors.Wrap(err, "getCoordinates: decode error")
	}

	if len(cities) == 0 {
		return weatherserviceapi.CityType{}, errors.New(fmt.Sprintf("getCoordinates: no results for city %s", cityName))
	}

	return cities[0], nil
}

func getWeather(city weatherserviceapi.CityType) (weatherAPIResp, error) {
	url := fmt.Sprintf("%s?lat=%f&lon=%f&appid=%s&units=metric", apiWeatherURL, city.Lat, city.Lon, cl.apiKey)
	log.Printf("getWeather: URL=%s", strings.Replace(url, cl.apiKey, "***", 1))

	resp, err := http.Get(url)
	if err != nil {
		log.Printf("getWeather: request error: %v", err)
		return weatherAPIResp{}, fmt.Errorf("getWeather: request error: %w", err)
	}
	defer resp.Body.Close()

	log.Printf("getWeather: status=%s", resp.Status)

	if resp.StatusCode != http.StatusOK {
		return weatherAPIResp{}, errors.New("getWeather: non-200 response from API")
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return weatherAPIResp{}, fmt.Errorf("getWeather: read body error: %w", err)
	}

	if len(data) > 0 {
		sample := string(data)
		if len(sample) > 200 {
			sample = sample[:200] + "..."
		}
		log.Printf("getWeather: response sample=%s", sample)
	}

	var weatherResp weatherAPIResp
	if err := json.Unmarshal(data, &weatherResp); err != nil {
		log.Printf("getWeather: decode error: %v", err)
		return weatherAPIResp{}, fmt.Errorf("getWeather: decode error: %w", err)
	}

	return weatherResp, nil
}

func getWeatherForecast(city weatherserviceapi.CityType) ([]forecastAPIResp, error) {
	url := fmt.Sprintf("https://pro.openweathermap.org/data/2.5/forecast/hourly?lat=%f&lon=%f&appid=%s&units=metric", city.Lat, city.Lon, cl.apiKey)
	log.Printf("getWeatherForecast: URL=%s", strings.Replace(url, cl.apiKey, "***", 1))

	resp, err := http.Get(url)
	if err != nil {
		log.Printf("getWeatherForecast: request error: %v", err)
		return []forecastAPIResp{}, fmt.Errorf("getWeatherForecast: request error: %w", err)
	}
	defer resp.Body.Close()

	log.Printf("getWeatherForecast: status=%s", resp.Status)

	if resp.StatusCode != http.StatusOK {
		return []forecastAPIResp{}, errors.New("getWeatherForecast: non-200 response from API")
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return []forecastAPIResp{}, fmt.Errorf("getWeatherForecast: read body error: %w", err)
	}

	if len(data) > 0 {
		sample := string(data)
		if len(sample) > 200 {
			sample = sample[:200] + "..."
		}
		log.Printf("getWeatherForecast: response sample=%s", sample)
	}

	var forecastResp listForecastAPIResp
	if err := json.Unmarshal(data, &forecastResp); err != nil {
		log.Printf("getWeatherForecast: decode error: %v", err)
		return []forecastAPIResp{}, fmt.Errorf("getWeatherForecast: decode error: %w", err)
	}

	if forecastResp.Cnt == 0 || len(forecastResp.List) == 0 {
		return []forecastAPIResp{}, errors.New("getWeatherForecast: empty forecast data")
	}

	// Return the first day's forecast as a sample
	return forecastResp.List[0:24], nil
}
