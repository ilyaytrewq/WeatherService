package weatherserviceapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/pkg/rabbit"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/pkg/usecases"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/repo/sqlusers"
)

var (
	DB           *sql.DB
	ErrUserExist = usecases.ErrUserExist
)

func InitPostgres() error {
	host := os.Getenv("POSTGRES_HOST")
	port := os.Getenv("POSTGRES_PORT")
	user := os.Getenv("POSTGRES_USER")
	password := os.Getenv("POSTGRES_PASSWORD")
	dbname := os.Getenv("POSTGRES_DB")

	if host == "" || port == "" || user == "" || dbname == "" {
		return fmt.Errorf("postgres environment variables are not set properly")
	}

	psqlInfo := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		host, port, user, password, dbname)

	var err error
	DB, err = sql.Open("postgres", psqlInfo)
	if err != nil {
		return fmt.Errorf("failed to open Postgres: %w", err)
	}

	if err = DB.Ping(); err != nil {
		return fmt.Errorf("failed to ping Postgres: %w", err)
	}

	_, err = DB.Exec(`
		CREATE TABLE IF NOT EXISTS users (
			email VARCHAR(255) NOT NULL PRIMARY KEY,
			password_hash VARCHAR(255) NOT NULL,
			cities TEXT[] DEFAULT '{}'
		);
	`)
	if err != nil {
		return fmt.Errorf("failed to create users table: %w", err)
	}

	startPeriodicEmailSending(10 * 60)

	return nil
}

func CreateUser(r *http.Request) error {
	var userData usecases.UserData
	if err := json.NewDecoder(r.Body).Decode(&userData); err != nil {
		log.Printf("createUser: decode error: %v", err)
		return fmt.Errorf("createUser: decode error: %w", err)
	}

	uc, err := getUseCases()
	if err != nil {
		return fmt.Errorf("createUser: %w", err)
	}

	if err := uc.CreateUser(r.Context(), userData); err != nil {
		return err
	}
	return nil
}

func ChangeUserData(r *http.Request) error {
	var req usecases.UserData
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		log.Printf("changeUserData: decode error: %v", err)
		return fmt.Errorf("changeUserData: decode error: %w", err)
	}

	uc, err := getUseCases()
	if err != nil {
		return fmt.Errorf("changeUserData: %w", err)
	}

	if err := uc.ChangeUserData(r.Context(), req); err != nil {
		return err
	}
	return nil
}

func GetUserData(r *http.Request) (usecases.UserData, error) {
	req := struct {
		Email    string
		Password string
	}{
		Email:    r.URL.Query().Get("email"),
		Password: r.URL.Query().Get("password"),
	}

	uc, err := getUseCases()
	if err != nil {
		return usecases.UserData{}, fmt.Errorf("getUserData: %w", err)
	}

	return uc.GetUserData(r.Context(), req.Email, req.Password)
}

func DeleteUser(r *http.Request) error {
	var req usecases.UserData
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		log.Printf("deleteUser: decode error: %v", err)
		return fmt.Errorf("deleteUser: decode error: %w", err)
	}

	uc, err := getUseCases()
	if err != nil {
		return fmt.Errorf("deleteUser: %w", err)
	}

	if err := uc.DeleteUser(r.Context(), req); err != nil {
		return err
	}
	return nil
}

func sendWeatherEmails() error {
	uc, err := getUseCases()
	if err != nil {
		return fmt.Errorf("sendWeatherEmails: %w", err)
	}

	return uc.SendWeatherEmails(context.Background())
}

func startPeriodicEmailSending(intervalSeconds int) {
	uc, err := getUseCases()
	if err != nil {
		log.Printf("startPeriodicEmailSending: %v", err)
		return
	}

	uc.StartPeriodicEmailSending(time.Duration(intervalSeconds) * time.Second)
}

var (
	defaultUseCases   *usecases.UseCases
	defaultUseCasesMu = &sync.Mutex{}
)

func getUseCases() (*usecases.UseCases, error) {
	defaultUseCasesMu.Lock()
	defer defaultUseCasesMu.Unlock()

	if defaultUseCases != nil {
		return defaultUseCases, nil
	}
	if DB == nil {
		return nil, errors.New("usecases: database is not initialized")
	}

	weatherClient, err := getWeatherClient()
	if err != nil {
		log.Printf("usecases: weather client init error: %v", err)
	}

	defaultUseCases = usecases.NewUseCases(usecases.Deps{
		Users:   sqlusers.NewStore(DB),
		Cities:  NewCityStore(),
		Weather: weatherClient,
		Email:   rabbit.NewRabbitClient(),
		Logger:  log.Default(),
	})

	return defaultUseCases, nil
}
