package redis

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

type Message struct {
	ID     string
	Values map[string]interface{}
}

type StreamManager struct {
	client *RedisStore
	stream string
	group  string
}

func NewStreamManager(client *RedisStore, stream string, group string) *StreamManager {
	return &StreamManager{
		client: client,
		stream: stream,
		group:  group,
	}
}

func (s *StreamManager) CreateGroup(ctx context.Context) error {
	err := s.client.Client.XGroupCreateMkStream(ctx, s.stream, s.group, "$").Err()

	if err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		return fmt.Errorf("failed to create group: %w", err)
	}
	return nil
}

func (s *StreamManager) AddMessage(ctx context.Context, values map[string]interface{}) (string, error) {
	id, err := s.client.Client.XAdd(ctx, &redis.XAddArgs{
		Stream: s.stream,
		ID:     "*",
		Values: values,
	}).Result()

	if err != nil {
		return "", fmt.Errorf("failed to add message: %w", err)
	}
	return id, nil
}

func (s *StreamManager) ReadMessages(ctx context.Context, count int64, block time.Duration) ([]Message, error) {
	streams, err := s.client.Client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    s.group,
		Consumer: "consumer-1",
		Streams:  []string{s.stream, ">"},
		Count:    count,
		Block:    block,
	}).Result()

	if err == redis.Nil {
		return []Message{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read messages: %w", err)
	}

	var messages []Message
	for _, stream := range streams {
		for _, msg := range stream.Messages {
			messages = append(messages, Message{
				ID:     msg.ID,
				Values: msg.Values,
			})
		}
	}

	return messages, nil
}

func (s *StreamManager) AcknowledgeMessage(ctx context.Context, id string) error {
	err := s.client.Client.XAck(ctx, s.stream, s.group, id).Err()
	if err != nil {
		return fmt.Errorf("failed to ack message: %w", err)
	}
	return nil
}

func (s *StreamManager) Consume(ctx context.Context, consumerName string, handler func(Message) error) error {
	log.Printf("Starting consumer %s for group %s on stream %s", consumerName, s.group, s.stream)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:

			streams, err := s.client.Client.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group:    s.group,
				Consumer: consumerName,
				Streams:  []string{s.stream, ">"},
				Count:    10,
				Block:    2 * time.Second,
			}).Result()

			if err != nil {
				if err == redis.Nil {
					continue
				}
				if err == context.Canceled {
					return nil
				}
				log.Printf("Error reading messages: %v", err)
				time.Sleep(1 * time.Second)
				continue
			}

			for _, stream := range streams {
				for _, msg := range stream.Messages {
					message := Message{
						ID:     msg.ID,
						Values: msg.Values,
					}

					if err := handler(message); err != nil {
						log.Printf("Error processing message %s: %v", msg.ID, err)
						continue
					}

					if err := s.AcknowledgeMessage(ctx, msg.ID); err != nil {
						log.Printf("Error acknowledging message %s: %v", msg.ID, err)
					}
				}
			}
		}
	}
}
