package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	RedisAddr     string
	RedisPassword string
	RedisDB       int
	StreamName    string
	GroupName     string
	ConsumerName  string
}

func LoadConfig() Config {
	return Config{
		RedisAddr:     getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword: getEnv("REDIS_PASSWORD", ""),
		RedisDB:       getEnvInt("REDIS_DB", 0),
		StreamName:    getEnv("REDIS_STREAM", "redibus-stream"),
		GroupName:     getEnv("REDIS_GROUP", "redibus-group"),
		ConsumerName:  getEnv("REDIS_CONSUMER", "consumer-"+strconv.FormatInt(time.Now().Unix(), 10)),
	}
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if value, ok := os.LookupEnv(key); ok {
		if i, err := strconv.Atoi(value); err == nil {
			return i
		}
	}
	return fallback
}
