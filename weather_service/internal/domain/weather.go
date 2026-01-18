package domain

type WeatherMain struct {
	Temp      float32 `json:"temp"`
	FeelsLike float32 `json:"feels_like"`
	Pressure  int16   `json:"pressure"`
}

type WeatherWind struct {
	Speed float32 `json:"speed"`
	Deg   int16   `json:"deg"`
}

type ForecastWind struct {
	Speed float32 `json:"speed"`
}

type WeatherDescription struct {
	Description string `json:"description"`
}

type CurrentWeather struct {
	Dt   int64       `json:"dt"`
	Main WeatherMain `json:"main"`
	Wind WeatherWind `json:"wind"`
}

type ForecastEntry struct {
	Dt      int64                `json:"dt"`
	Main    WeatherMain          `json:"main"`
	Wind    ForecastWind         `json:"wind"`
	Weather []WeatherDescription `json:"weather"`
}
