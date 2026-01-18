package main

import (
	"fmt"
	"net/http"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/handelrs"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/weatherserviceapi"
)

func main() {

	if err := weatherserviceapi.InitPostgres(); err != nil {
		fmt.Printf("Failed to initialize Postgres: %v\n", err)
		return
	} else {
		fmt.Printf("Connected to Postgres successfully: %v\n", weatherserviceapi.DB)
	}

	if err := weatherAPI.InitRabbit(); err != nil {
		fmt.Printf("Failed to initialize RabbitMQ: %v\n", err)
		return
	} else {
		fmt.Printf("Connected to RabbitMQ successfully\n")
	}

	fmt.Println("Starting server on :8080")
	if err := http.ListenAndServe(":8080", handelrs.NewRouter()); err != nil {
		fmt.Printf("Server failed to start: %v\n", err)
	}
}

func run() error {
	return nil
}
