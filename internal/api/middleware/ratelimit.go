package middleware

import (
	"net/http"

	"github.com/redis/go-redis/v9"

	"gitlab.com/mohsenemne/sms-gateway/internal/config"
)

type RateLimiter struct {
	rdb *redis.Client
	cfg *config.Config
}

func NewRateLimiter(rdb *redis.Client, cfg *config.Config) *RateLimiter {
	return &RateLimiter{rdb: rdb, cfg: cfg}
}

func (l *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		client := r.Header.Get("X-Client-ID")
		if client == "" {
			http.Error(w, "missing client id", 400)
			return
		}

		key := "rate:" + client
		allowed, _ := l.rdb.Eval(r.Context(), `
local tokens = redis.call("GET", KEYS[1])
if not tokens then
  redis.call("SET", KEYS[1], ARGV[1], "EX", 1)
  return 1
end
if tonumber(tokens) > 0 then
  redis.call("DECR", KEYS[1])
  return 1
end
return 0
`, []string{key}, l.cfg.RPSLimit).Int()

		if allowed == 0 {
			http.Error(w, "rate limit exceeded", 429)
			return
		}
		next.ServeHTTP(w, r)
	})
}
