package queue

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisStreamProducer publishes task messages to Redis Streams, providing
// an alternative to Kafka for environments that do not run a Kafka cluster.
type RedisStreamProducer struct {
	client *redis.Client
}

// NewRedisStreamProducer wraps an existing Redis client as a stream-based Producer.
func NewRedisStreamProducer(client *redis.Client) *RedisStreamProducer {
	return &RedisStreamProducer{client: client}
}

// Publish adds the payload to a Redis Stream whose name corresponds to the
// priority topic.  The stream entry contains "payload" and (optionally) "key".
func (p *RedisStreamProducer) Publish(ctx context.Context, payload []byte, opts ...PublishOption) error {
	o := NewPublishOptions(opts...)
	stream := ResolveTopic(o)

	values := map[string]interface{}{
		"payload": string(payload),
	}
	if o.Key != "" {
		values["key"] = o.Key
	}

	args := &redis.XAddArgs{
		Stream: stream,
		Values: values,
	}

	if err := p.client.XAdd(ctx, args).Err(); err != nil {
		return fmt.Errorf("redis stream publish to %s: %w", stream, err)
	}
	return nil
}

// Close is a no-op because the Redis client lifecycle is managed by the caller
// (typically RedisStore).
func (p *RedisStreamProducer) Close() error {
	return nil
}

// ---------------------------------------------------------------------------
// RedisStreamConsumer
// ---------------------------------------------------------------------------

// RedisStreamConsumer reads messages from Redis Streams using consumer groups.
type RedisStreamConsumer struct {
	client   *redis.Client
	group    string
	consumer string
}

// NewRedisStreamConsumer creates a Redis Streams consumer that will join the
// given consumer group when Subscribe is called.
func NewRedisStreamConsumer(client *redis.Client, group, consumer string) *RedisStreamConsumer {
	return &RedisStreamConsumer{
		client:   client,
		group:    group,
		consumer: consumer,
	}
}

// Subscribe starts consuming from the specified streams and invokes handler for
// each message. It blocks until ctx is cancelled.
func (c *RedisStreamConsumer) Subscribe(ctx context.Context, topics []string, handler MessageHandler) error {
	// Ensure consumer groups exist for all topics.
	for _, topic := range topics {
		err := c.client.XGroupCreateMkStream(ctx, topic, c.group, "$").Err()
		if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
			return fmt.Errorf("xgroup create %s/%s: %w", topic, c.group, err)
		}
	}

	// Build the streams argument: [topic1, topic2, ..., ">", ">", ...]
	streams := make([]string, 0, len(topics)*2)
	streams = append(streams, topics...)
	for range topics {
		streams = append(streams, ">")
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		results, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.group,
			Consumer: c.consumer,
			Streams:  streams,
			Count:    10,
			Block:    5 * time.Second,
		}).Result()
		if err != nil {
			if ctx.Err() != nil {
				return nil // context cancelled, normal shutdown
			}
			if err == redis.Nil {
				continue // no new messages, retry
			}
			return fmt.Errorf("xreadgroup: %w", err)
		}

		for _, stream := range results {
			for _, xMsg := range stream.Messages {
				payload, _ := xMsg.Values["payload"].(string)
				key, _ := xMsg.Values["key"].(string)

				qMsg := Message{
					Topic:   stream.Stream,
					Key:     key,
					Payload: []byte(payload),
				}
				if err := handler(ctx, qMsg); err != nil {
					log.Printf("[RedisStreamConsumer] handler error on stream %s: %v", stream.Stream, err)
				}

				// Acknowledge the message after processing.
				c.client.XAck(ctx, stream.Stream, c.group, xMsg.ID)
			}
		}
	}
}

// Close is a no-op because the Redis client lifecycle is managed by the caller.
func (c *RedisStreamConsumer) Close() error {
	return nil
}
