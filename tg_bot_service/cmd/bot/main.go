package main

import (
	"github.com/ilyaytrewq/tg_bot_service/internal/Initializer"
	"github.com/ilyaytrewq/tg_bot_service/internal/config"
)

func main() {
	run()
}

func run() {
	loggerCfg, err := config.LoggerConfigFromEnv()
	if err != nil {
		panic(err)
	}

	botConfig, err := config.BotConfigFromENV()
	if err != nil {
		panic(err)
	}
	weatherConfig, err := config.WeatherConfigFromENV()
	if err != nil {
		panic(err)
	}

	initializer := Initializer.NewInitializer(loggerCfg, botConfig, weatherConfig)
	if err := initializer.Init(); err != nil {
		panic(err)
	}

	if err := initializer.Run(); err != nil {
		panic(err)
	}
}
