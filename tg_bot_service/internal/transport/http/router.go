package http

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"
)

type Messaging interface {
	SendToUser(ctxContext interface{ Done() <-chan struct{} }, tgUserID int64, text string) error
}

func NewRouter(msgSvc *ServiceAdapter, log *zerolog.Logger) http.Handler {
	r := chi.NewRouter()

	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	r.Route("/v1", func(r chi.Router) {
		r.Post("/messages/send", NewSendHandler(msgSvc, log).ServeHTTP)
	})

	return r
}
