package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisStore struct {
	Client *redis.Client
	Ctx    context.Context
}

type Config struct {
	Addr     string
	Password string
	DB       int

	DialTimeout time.Duration
}

func NewRedisStore(cfg Config) (*RedisStore, error) {

	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 5 * time.Second
	}

	client := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  0,
		WriteTimeout: 5 * time.Second,
	})

	ctx := context.Background()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis at %s: %w", cfg.Addr, err)
	}

	return &RedisStore{
		Client: client,
		Ctx:    ctx,
	}, nil
}

func (r *RedisStore) Close() error {
	return r.Client.Close()
}
