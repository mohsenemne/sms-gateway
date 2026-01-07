package config

import (
	"errors"
	"os"
	"strconv"
)

type Config struct {
	Port        int
	PostgresDSN string
	RedisAddr   string
	RPSLimit    int
}

func Load() (*Config, error) {
	port, err := strconv.Atoi(getEnv("PORT", "8080"))
	if err != nil {
		return nil, errors.New("invalid PORT")
	}

	rpsLimit, _ := strconv.Atoi(getEnv("RPS_LIMIT", "10"))

	cfg := &Config{
		Port:        port,
		PostgresDSN: getEnv("POSTGRES_DSN", ""),
		RedisAddr:   getEnv("REDIS_ADDR", "localhost:6379"),
		RPSLimit:    rpsLimit,
	}

	// Required fields
	if cfg.PostgresDSN == "" {
		return nil, errors.New("POSTGRES_DSN is required")
	}

	return cfg, nil
}

// helper to read env with default
func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}
