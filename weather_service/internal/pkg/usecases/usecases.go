package usecases

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
)

type Deps struct {
	Users   UserStore
	Cities  CityStore
	Weather WeatherForecastProvider
	Email   EmailPublisher
	Hasher  PasswordHasher
	Logger  Logger
}

type UseCases struct {
	users   UserStore
	cities  CityStore
	weather WeatherForecastProvider
	email   EmailPublisher
	hasher  PasswordHasher
	logger  Logger
}

func NewUseCases(deps Deps) *UseCases {
	hasher := deps.Hasher
	if hasher == nil {
		hasher = BcryptHasher{}
	}
	logger := deps.Logger
	if logger == nil {
		logger = log.Default()
	}
	return &UseCases{
		users:   deps.Users,
		cities:  deps.Cities,
		weather: deps.Weather,
		email:   deps.Email,
		hasher:  hasher,
		logger:  logger,
	}
}

func (uc *UseCases) CreateUser(ctx context.Context, data UserData) error {
	if err := validateUserCredentials(data.Email, data.Password); err != nil {
		return err
	}
	users, err := uc.ensureUsers()
	if err != nil {
		return err
	}

	if _, err := users.GetByEmail(ctx, data.Email); err == nil {
		return ErrUserExist
	} else if !errors.Is(err, ErrUserNotFound) {
		return fmt.Errorf("createUser: get by email: %w", err)
	}

	uc.logf("createUser: email=%s cities=%v", data.Email, data.Cities)

	hash, err := uc.hasher.Hash(data.Password)
	if err != nil {
		return fmt.Errorf("createUser: hash password: %w", err)
	}

	cities := data.Cities
	if len(cities) > 0 {
		if uc.cities == nil {
			return missingDependency("city store")
		}
		cities, err = uc.cities.AddCities(ctx, cities)
		if err != nil {
			return fmt.Errorf("createUser: add cities: %w", err)
		}
	}

	if err := users.Create(ctx, User{
		Email:        data.Email,
		PasswordHash: hash,
		Cities:       cities,
	}); err != nil {
		return fmt.Errorf("createUser: create user: %w", err)
	}

	uc.logf("createUser: user %s created", data.Email)
	uc.publishWelcomeEmailAsync(data.Email)
	return nil
}

func (uc *UseCases) ChangeUserData(ctx context.Context, data UserData) error {
	if err := validateUserCredentials(data.Email, data.Password); err != nil {
		return err
	}
	users, err := uc.ensureUsers()
	if err != nil {
		return err
	}
	if uc.cities == nil {
		return missingDependency("city store")
	}

	uc.logf("changeUserData: email=%s cities=%v", data.Email, data.Cities)

	user, err := users.GetByEmail(ctx, data.Email)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			return fmt.Errorf("changeUserData: user not found")
		}
		return fmt.Errorf("changeUserData: get by email: %w", err)
	}

	if err := uc.hasher.Compare(user.PasswordHash, data.Password); err != nil {
		return fmt.Errorf("changeUserData: incorrect password")
	}

	cities, err := uc.cities.AddCities(ctx, data.Cities)
	if err != nil {
		return fmt.Errorf("changeUserData: add cities: %w", err)
	}

	if err := users.UpdateCities(ctx, data.Email, cities); err != nil {
		return fmt.Errorf("changeUserData: update cities: %w", err)
	}

	uc.logf("changeUserData: user %s cities updated", data.Email)
	return nil
}

func (uc *UseCases) GetUserData(ctx context.Context, email, password string) (UserData, error) {
	if err := validateUserCredentials(email, password); err != nil {
		return UserData{}, err
	}
	users, err := uc.ensureUsers()
	if err != nil {
		return UserData{}, err
	}

	user, err := users.GetByEmail(ctx, email)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			return UserData{}, fmt.Errorf("getUserData: user not found")
		}
		return UserData{}, fmt.Errorf("getUserData: get by email: %w", err)
	}

	if err := uc.hasher.Compare(user.PasswordHash, password); err != nil {
		return UserData{}, fmt.Errorf("getUserData: incorrect password")
	}

	uc.logf("getUserData: success for %s, cities=%v", email, user.Cities)
	return UserData{
		Email:  email,
		Cities: user.Cities,
	}, nil
}

func (uc *UseCases) DeleteUser(ctx context.Context, data UserData) error {
	if err := validateUserCredentials(data.Email, data.Password); err != nil {
		return err
	}
	users, err := uc.ensureUsers()
	if err != nil {
		return err
	}

	user, err := users.GetByEmail(ctx, data.Email)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			return fmt.Errorf("deleteUser: user not found")
		}
		return fmt.Errorf("deleteUser: get by email: %w", err)
	}

	if err := uc.hasher.Compare(user.PasswordHash, data.Password); err != nil {
		return fmt.Errorf("deleteUser: incorrect password")
	}

	if err := users.DeleteByEmail(ctx, data.Email); err != nil {
		return fmt.Errorf("deleteUser: delete: %w", err)
	}

	uc.logf("deleteUser: user %s deleted", data.Email)
	return nil
}

func (uc *UseCases) SendWeatherEmails(ctx context.Context) error {
	users, err := uc.ensureUsers()
	if err != nil {
		return err
	}
	if uc.cities == nil {
		return missingDependency("city store")
	}
	if uc.weather == nil {
		return missingDependency("weather provider")
	}
	if uc.email == nil {
		return missingDependency("email publisher")
	}

	userList, err := users.ListUsers(ctx)
	if err != nil {
		return fmt.Errorf("sendWeatherEmails: list users: %w", err)
	}

	forecastCache := make(map[string][]domain.ForecastEntry)

	for _, user := range userList {
		if user.Email == "" || len(user.Cities) == 0 {
			continue
		}

		uc.logf("sendWeatherEmails: processing user %s with cities %v", user.Email, user.Cities)

		var forecastParts [][]domain.ForecastEntry
		var cities []string

		for _, cityName := range user.Cities {
			city, ok := uc.cities.GetCity(ctx, cityName)
			if !ok {
				added, err := uc.cities.AddCities(ctx, []string{cityName})
				if err != nil {
					uc.logf("sendWeatherEmails: add city %s error: %v", cityName, err)
					continue
				}
				if len(added) == 0 {
					continue
				}
				city, ok = uc.cities.GetCity(ctx, added[0])
				if !ok {
					continue
				}
				cityName = city.Name
			}

			forecast, ok := forecastCache[cityName]
			if !ok {
				forecast, err = uc.weather.GetForecast(ctx, city)
				if err != nil {
					uc.logf("sendWeatherEmails: forecast error for %s: %v", cityName, err)
					continue
				}
				forecastCache[cityName] = forecast
			}

			forecastParts = append(forecastParts, forecast)
			cities = append(cities, cityName)
		}

		if len(forecastParts) == 0 {
			uc.logf("sendWeatherEmails: no valid cities for user %s", user.Email)
			continue
		}

		body, err := uc.createEmailBody(forecastParts, cities)
		if err != nil {
			uc.logf("sendWeatherEmails: createEmailBody error for %s: %v", user.Email, err)
			continue
		}

		task := EmailTask{
			To:      user.Email,
			Subject: "Ежедневный прогноз погоды",
			Body:    body,
			Type:    "daily_forecast",
			Meta:    map[string]interface{}{"sent_by": "weather_service"},
		}

		ctxPub, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = uc.email.Publish(ctxPub, task)
		cancel()
		if err != nil {
			uc.logf("sendWeatherEmails: publish error for %s: %v", user.Email, err)
			continue
		}

		uc.logf("sendWeatherEmails: email task published for %s", user.Email)
	}

	return nil
}

func (uc *UseCases) StartPeriodicEmailSending(interval time.Duration) {
	if interval <= 0 {
		uc.logf("startPeriodicEmailSending: interval must be positive")
		return
	}

	uc.logf("startPeriodicEmailSending: interval=%s", interval)

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for range ticker.C {
			if err := uc.SendWeatherEmails(context.Background()); err != nil {
				uc.logf("startPeriodicEmailSending: send error: %v", err)
			} else {
				uc.logf("startPeriodicEmailSending: emails sent successfully")
			}
		}
	}()
}

func (uc *UseCases) publishWelcomeEmail(ctx context.Context, userEmail string) error {
	if uc.email == nil {
		return missingDependency("email publisher")
	}

	body := `<html>
		<body>
			<h1>Добро пожаловать в WeatherService!</h1>
			<p>Спасибо за регистрацию — мы будем присылать обновления по погоде в выбранных тобой городах.</p>
		</body>
	</html>`
	task := EmailTask{
		To:      userEmail,
		Subject: "Добро пожаловать в WeatherService!",
		Body:    body,
		Type:    "welcome",
		Meta:    map[string]interface{}{"sent_by": "weather_service"},
	}

	ctxPub, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := uc.email.Publish(ctxPub, task)
	cancel()
	if err != nil {
		return fmt.Errorf("publishWelcomeEmail: publish error: %w", err)
	}

	return nil
}

func (uc *UseCases) publishWelcomeEmailAsync(userEmail string) {
	if uc.email == nil {
		uc.logf("publishWelcomeEmail: email publisher is not configured")
		return
	}

	go func(email string) {
		if err := uc.publishWelcomeEmail(context.Background(), email); err != nil {
			uc.logf("publishWelcomeEmail: failed to publish welcome email for %s: %v", email, err)
		}
	}(userEmail)
}

func (uc *UseCases) createEmailBody(forecastParts [][]domain.ForecastEntry, cities []string) (string, error) {
	body := `<html>
        <body>
            <h1>Привет!</h1>
            <p>Вот твой ежедневный прогноз погоды:</p>`

	limit := len(forecastParts)
	if len(cities) < limit {
		limit = len(cities)
	}

	for i := 0; i < limit; i++ {
		forecast := forecastParts[i]
		if len(forecast) == 0 {
			continue
		}

		uc.logf("createEmailBody: forecast for city %s with %d entries", cities[i], len(forecast))
		body += fmt.Sprintf("<h2><b>%s</b></h2>", cities[i])
		body += "<ul>"

		for _, entry := range forecast {
			t := time.Unix(entry.Dt, 0).Format("02 Jan 15:04")
			desc := "N/A"
			if len(entry.Weather) > 0 {
				desc = entry.Weather[0].Description
			}
			body += fmt.Sprintf(
				"<li>%s: %.1f°C (ощущается как %.1f°C), давление %.1f мм.рт.ст, ветер %.1f м/с, %s</li>",
				t,
				entry.Main.Temp,
				entry.Main.FeelsLike,
				float32(entry.Main.Pressure)*0.75,
				entry.Wind.Speed,
				desc,
			)
		}
		body += "</ul>"
	}

	body += `
            <p>Спасибо, что используешь наш сервис!</p>
        </body>
    </html>`

	return body, nil
}

func (uc *UseCases) ensureUsers() (UserStore, error) {
	if uc.users == nil {
		return nil, missingDependency("user store")
	}
	return uc.users, nil
}

func (uc *UseCases) logf(format string, args ...any) {
	if uc.logger == nil {
		return
	}
	uc.logger.Printf(format, args...)
}

func validateUserCredentials(email, password string) error {
	if email == "" || password == "" {
		return errors.New("email and password are required")
	}
	return nil
}

func missingDependency(name string) error {
	return fmt.Errorf("%s is not configured", name)
}
