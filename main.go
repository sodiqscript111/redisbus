package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"RediBus/internal/config"
	"RediBus/internal/redis"
)

func main() {
	cfg := config.LoadConfig()
	log.Printf("Starting RediBus with config: %+v", cfg)

	store, err := redis.NewRedisStore(redis.Config{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	if err != nil {
		log.Fatalf("Failed to initialize Redis store: %v", err)
	}
	defer store.Close()

	streamManager := redis.NewStreamManager(store, cfg.StreamName, cfg.GroupName)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := streamManager.EnsureGroup(ctx); err != nil {
		log.Fatalf("Failed to ensure consumer group: %v", err)
	}

	go func() {
		err := streamManager.Consume(ctx, cfg.ConsumerName, func(msg redis.Message) error {
			log.Printf("Received message: ID=%s, Values=%v", msg.ID, msg.Values)
			time.Sleep(100 * time.Millisecond)
			return nil
		})
		if err != nil && err != context.Canceled {
			log.Printf("Consumer loop stopped with error: %v", err)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutting down...")
	cancel()
	time.Sleep(1 * time.Second)
	log.Println("Goodbye!")
}
