package Initializer

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ilyaytrewq/tg_bot_service/internal/service"
	"github.com/ilyaytrewq/tg_bot_service/internal/telegram"
	httptransport "github.com/ilyaytrewq/tg_bot_service/internal/transport/http"
	tgtransport "github.com/ilyaytrewq/tg_bot_service/internal/transport/telegram"
	"github.com/pkg/errors"

	"github.com/ilyaytrewq/tg_bot_service/internal/repo"
	"github.com/ilyaytrewq/tg_bot_service/internal/repo/weather_repo"

	"github.com/ilyaytrewq/tg_bot_service/internal/config"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

type Initializer struct {
	loggerCfg config.LoggerConfig
	botCfg    config.BotConfig
	repoCfg   config.WeatherConfig

	repository repo.UserRepository
	sender     telegram.Sender
	regSvc     *service.RegistrationService
	msgSvc     *service.MessagingService

	tgHandler  *tgtransport.Handler
	httpServer *http.Server
}

func NewInitializer(loggerCfg config.LoggerConfig, botCfg config.BotConfig, weatherCfg config.WeatherConfig) *Initializer {
	return &Initializer{
		loggerCfg: loggerCfg,
		botCfg:    botCfg,
		repoCfg:   weatherCfg,

		repository: nil,
	}
}

func (i *Initializer) Init() error {
	if err := i.initLogger(); err != nil {
		return errors.Wrap(err, "init logger error")
	}
	if err := i.initRepo(); err != nil {
		return errors.Wrap(err, "init repo error")
	}

	if err := i.initSender(); err != nil {
		return errors.Wrap(err, "init sender error")
	}

	if err := i.initRegistrationService(); err != nil {
		return errors.Wrap(err, "init registration service error")
	}

	if err := i.initMessagingService(); err != nil {
		return errors.Wrap(err, "init messaging service error")
	}

	if err := i.initTgHandler(); err != nil {
		return errors.Wrap(err, "init tg handler error")
	}

	if err := i.initHTTPServer(); err != nil {
		return errors.Wrap(err, "init http server error")
	}
	return nil
}

func (i *Initializer) Run() error {
	//ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	//defer stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 2)

	go func() {
		log.Info().Msg(fmt.Sprintf("http server started addr %v", i.botCfg.HTTPAddr))
		if err := i.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	go func() {
		log.Info().Msg("telegram polling started")
		if err := i.tgHandler.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errCh <- err
		}
	}()

	log.Info().Msg("telegram listener started")
	fmt.Println("waiting for incoming requests")
	select {
	case <-ctx.Done():
		log.Info().Msg("shutdown requested")
		fmt.Println("shutdown requested")
	case err := <-errCh:
		log.Error().Err(err).Msg("fatal error")
		fmt.Println("fatal error", err.Error())
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_ = i.httpServer.Shutdown(shutdownCtx)
	log.Info().Msg("Tg Bot Service Stopped")
	return nil
}

func (i *Initializer) initLogger() error {
	level, err := zerolog.ParseLevel(strings.ToLower(i.loggerCfg.LogLevel))
	if err != nil {
		return errors.Wrap(err, "error parsing log level")
	}

	log.WithLevel(level)
	zerolog.SetGlobalLevel(level)
	return nil
}

func (i *Initializer) initRepo() error {
	repository, err := weather_repo.NewWeatherRepo(i.repoCfg)
	if err != nil {
		return errors.Wrap(err, "init repo error")
	}

	i.repository = repository
	return nil
}

func (i *Initializer) initSender() error {
	sender, err := telegram.NewBotSender(i.botCfg.BotToken)
	if err != nil {
		return errors.Wrap(err, "init sender error")
	}

	i.sender = sender
	return nil
}

func (i *Initializer) initRegistrationService() error {
	regSvc, err := service.NewRegistrationService(i.repository)
	if err != nil {
		return errors.Wrap(err, "init registration service error")
	}

	i.regSvc = regSvc
	return nil
}

func (i *Initializer) initMessagingService() error {
	msgSvc, err := service.NewMessagingService(i.repository, i.sender)
	if err != nil {
		return errors.Wrap(err, "init messaging service error")
	}

	i.msgSvc = msgSvc
	return nil
}

func (i *Initializer) initTgHandler() error {
	tgHandler, err := tgtransport.NewHandler(i.sender, i.regSvc, &zerolog.Logger{})
	if err != nil {
		return errors.Wrap(err, "init tg handler error")
	}

	i.tgHandler = tgHandler
	return nil
}

func (i *Initializer) initHTTPServer() error {
	httpServer := &http.Server{
		Addr:              i.botCfg.HTTPAddr,
		Handler:           httptransport.NewRouter(httptransport.NewServiceAdapter(i.msgSvc), &zerolog.Logger{}),
		ReadHeaderTimeout: 5 * time.Second,
	}

	i.httpServer = httpServer
	return nil
}
