package weatherserviceapi

import (
	"context"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
)

type CityStore struct{}

func NewCityStore() *CityStore {
	return &CityStore{}
}

func (s *CityStore) AddCities(ctx context.Context, cities []string) ([]string, error) {
	return addCitiesToDB(ctx, cities)
}

func (s *CityStore) GetCity(ctx context.Context, name string) (domain.City, bool) {
	mapMu.RLock()
	defer mapMu.RUnlock()
	city, ok := mapOfCities[name]
	return city, ok
}
