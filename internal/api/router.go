package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"

	apimw "gitlab.com/mohsenemne/sms-gateway/internal/api/middleware"
	"gitlab.com/mohsenemne/sms-gateway/internal/config"
	"gitlab.com/mohsenemne/sms-gateway/internal/queue"
	"gitlab.com/mohsenemne/sms-gateway/internal/store"

	"github.com/redis/go-redis/v9"
)

func NewRouter(db store.Store, q queue.Queue, rdb *redis.Client, cfg *config.Config) http.Handler {
	limiter := apimw.NewRateLimiter(rdb, cfg)

	svc := NewServicer(db, q)
	handler := NewHandler(svc)

	r := chi.NewRouter()

	r.Use(chimw.RequestID, chimw.RealIP, chimw.Recoverer, chimw.Logger)

	r.Use(limiter.Middleware)

	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("OK"))
	})

	r.Route("/v1", func(r chi.Router) {
		r.Post("/send", handler.SendSMS)
		r.Get("/clients/{id}/messages", handler.ListMessages)
	})

	return r
}
