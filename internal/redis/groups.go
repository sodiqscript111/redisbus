package redis

import (
	"context"
	"fmt"
	"log"
)

func (s *StreamManager) EnsureGroup(ctx context.Context) error {

	exists, err := s.client.Client.Exists(ctx, s.stream).Result()
	if err != nil {
		return fmt.Errorf("failed to check if stream exists: %w", err)
	}

	if exists == 0 {
		log.Printf("Stream %s does not exist, creating it with group %s", s.stream, s.group)
		err = s.client.Client.XGroupCreateMkStream(ctx, s.stream, s.group, "$").Err()
		if err != nil {
			return fmt.Errorf("failed to create group and stream: %w", err)
		}
		return nil
	}

	err = s.client.Client.XGroupCreate(ctx, s.stream, s.group, "$").Err()
	if err != nil {
		if err != nil {
			return nil
		}
		return fmt.Errorf("failed to create group: %w", err)
	}

	return nil
}
