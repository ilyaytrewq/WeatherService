package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/ilyaytrewq/tg_bot_service/internal/service"
	"github.com/rs/zerolog"
)

type ServiceAdapter struct {
	svc *service.MessagingService
}

func NewServiceAdapter(svc *service.MessagingService) *ServiceAdapter {
	return &ServiceAdapter{svc: svc}
}

func (a *ServiceAdapter) SendToUser(ctx context.Context, tgUserID int64, text string) error {
	return a.svc.SendToUser(ctx, tgUserID, text)
}

type SendHandler struct {
	svc *ServiceAdapter
	log *zerolog.Logger
}

func NewSendHandler(svc *ServiceAdapter, log *zerolog.Logger) *SendHandler {
	return &SendHandler{svc: svc, log: log}
}

type sendRequest struct {
	UserID int64  `json:"user_id"`
	Text   string `json:"text"`
}

type sendResponse struct {
	Status string `json:"status"`
}

func (h *SendHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	var req sendRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.UserID == 0 || req.Text == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "user_id and text are required"})
		return
	}

	err := h.svc.SendToUser(ctx, req.UserID, req.Text)
	if err != nil {
		if errors.Is(err, service.ErrUserNotRegistered) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "user not registered (send /start first)"})
			return
		}
		h.log.Error().Err(err).Msg("send error")
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		return
	}

	writeJSON(w, http.StatusOK, sendResponse{Status: "sent"})
}

func decodeJSON(r *http.Request, v any) error {
	defer r.Body.Close()

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("invalid json: %w", err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
