package telegram

import (
	"context"
	"fmt"
	"strings"

	"github.com/rs/zerolog"

	"github.com/pkg/errors"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"

	"github.com/ilyaytrewq/tg_bot_service/internal/service"
	"github.com/ilyaytrewq/tg_bot_service/internal/telegram"
)

type Handler struct {
	sender telegram.Sender
	regSvc *service.RegistrationService
	log    *zerolog.Logger
}

func NewHandler(sender telegram.Sender, regSvc *service.RegistrationService, log *zerolog.Logger) (*Handler, error) {
	return &Handler{
		sender: sender,
		regSvc: regSvc,
		log:    log,
	}, nil
}

func (h *Handler) Run(ctx context.Context) error {
	updates, err := h.sender.Updates(ctx)
	if err != nil {
		return errors.Wrap(err, "failed to fetch updates")
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case upd, ok := <-updates:
			if !ok {
				return nil
			}
			h.handleUpdate(ctx, upd)
		}
	}
}

func (h *Handler) handleUpdate(ctx context.Context, upd tgbotapi.Update) {
	if upd.Message == nil {
		return
	}
	msg := upd.Message

	if msg.From == nil {
		return
	}

	text := strings.TrimSpace(msg.Text)
	if text == "" {
		return
	}

	if text == "/start" || strings.HasPrefix(text, "/start ") {
		u, created, err := h.regSvc.RegisterStart(ctx, msg.From.ID, msg.Chat.ID, msg.From.UserName)
		if err != nil {
			h.log.Error().Err(err).Msg("register error")
			_ = h.sender.SendText(ctx, msg.Chat.ID, "Не получилось зарегистрировать. Попробуй позже.")
			return
		}

		if created {
			_ = h.sender.SendText(ctx, msg.Chat.ID,
				fmt.Sprintf("Привет! Ты зарегистрирован.\nТвой user_id: %d", u.TelegramUserID),
			)
		} else {
			_ = h.sender.SendText(ctx, msg.Chat.ID,
				fmt.Sprintf("Ты уже зарегистрирован.\nТвой user_id: %d", u.TelegramUserID),
			)
		}
		return
	}

	_ = h.sender.SendText(ctx, msg.Chat.ID, "Напиши /start для регистрации.")
}
