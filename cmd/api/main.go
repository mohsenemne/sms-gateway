package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/redis/go-redis/v9"

	"gitlab.com/mohsenemne/sms-gateway/internal/api"
	"gitlab.com/mohsenemne/sms-gateway/internal/config"
	"gitlab.com/mohsenemne/sms-gateway/internal/queue"
	"gitlab.com/mohsenemne/sms-gateway/internal/store"

	"gitlab.com/mohsenemne/sms-gateway/internal/worker"
	"gitlab.com/mohsenemne/sms-gateway/pkg/logger"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		logger.Log.Fatalf("failed to load config: %v", err)
	}

	logger.Log.Info("starting SMS Gateway API")

	db, err := store.NewPostgres(cfg.PostgresDSN)
	if err != nil {
		logger.Log.Fatalf("failed to connect to Postgres with error: %v", err)
	}

	redisClient := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})

	redisQueue := queue.NewRedis(redisClient)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	consumer := worker.NewConsumer(redisQueue, db, time.Second*10)
	go consumer.Start(ctx)

	dispatcher := worker.NewDispatcher(redisQueue, db, time.Millisecond*10, 100)
	go dispatcher.Start(ctx)

	r := api.NewRouter(db, redisQueue, redisClient, cfg)

	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Port),
		Handler: r,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)

	go func() {
		logger.Log.Infof("HTTP server listening on port: %d", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Log.Fatalf("HTTP server failed with error: %v", err)
		}
	}()

	<-stop
	logger.Log.Info("shutting down server...")

	ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Log.Errorf("server shutdown error: %v", err)
	}

	logger.Log.Info("server stopped gracefully")
}
