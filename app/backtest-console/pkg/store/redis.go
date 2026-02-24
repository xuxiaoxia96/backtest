package store

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	taskKeyPrefix    = "task:"
	pendingCountKey  = "backtest:pending_count"
	workerKeyPattern = "worker:*"
	taskStatusTTL    = 24 * time.Hour
)

// RedisStore provides Redis-backed caching for task status and progress,
// pending-task counting, and worker status lookups.
type RedisStore struct {
	client *redis.Client
}

// NewRedisStore creates a Redis client, pings the server, and returns the store.
func NewRedisStore(addr, password string, db int) (*RedisStore, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping: %w", err)
	}

	return &RedisStore{client: client}, nil
}

// Client returns the underlying redis.Client so other packages (e.g. RedisStreamProducer) can share it.
func (s *RedisStore) Client() *redis.Client {
	return s.client
}

// ---------------------------------------------------------------------------
// Task status cache
// ---------------------------------------------------------------------------

// SetTaskStatus stores the task status and optional extra fields as a hash
// with a 24-hour TTL.
func (s *RedisStore) SetTaskStatus(ctx context.Context, taskID, status string, extra map[string]any) error {
	key := taskKeyPrefix + taskID

	fields := map[string]any{
		"status":     status,
		"updated_at": time.Now().UnixMilli(),
	}
	for k, v := range extra {
		fields[k] = v
	}

	pipe := s.client.Pipeline()
	pipe.HSet(ctx, key, fields)
	pipe.Expire(ctx, key, taskStatusTTL)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("set task status %s: %w", taskID, err)
	}
	return nil
}

// GetTaskStatus returns all hash fields for the given task from Redis.
// Returns an empty map (not an error) when the key does not exist.
func (s *RedisStore) GetTaskStatus(ctx context.Context, taskID string) (map[string]string, error) {
	key := taskKeyPrefix + taskID
	result, err := s.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("get task status %s: %w", taskID, err)
	}
	return result, nil
}

// SetTaskProgress updates the progress fields in the task hash.
func (s *RedisStore) SetTaskProgress(ctx context.Context, taskID string, current, total int) error {
	key := taskKeyPrefix + taskID

	var percent float64
	if total > 0 {
		percent = float64(current) / float64(total) * 100.0
	}

	fields := map[string]any{
		"progress_current": current,
		"progress_total":   total,
		"progress_percent": fmt.Sprintf("%.2f", percent),
		"updated_at":       time.Now().UnixMilli(),
	}

	pipe := s.client.Pipeline()
	pipe.HSet(ctx, key, fields)
	pipe.Expire(ctx, key, taskStatusTTL)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("set task progress %s: %w", taskID, err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Pending count
// ---------------------------------------------------------------------------

// GetPendingTaskCount returns the current number of pending tasks.
func (s *RedisStore) GetPendingTaskCount(ctx context.Context) (int64, error) {
	val, err := s.client.Get(ctx, pendingCountKey).Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("get pending count: %w", err)
	}
	n, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse pending count: %w", err)
	}
	return n, nil
}

// IncrPendingCount atomically increments the pending task counter.
func (s *RedisStore) IncrPendingCount(ctx context.Context) error {
	if err := s.client.Incr(ctx, pendingCountKey).Err(); err != nil {
		return fmt.Errorf("incr pending count: %w", err)
	}
	return nil
}

// DecrPendingCount atomically decrements the pending task counter,
// clamping at zero to avoid negative values.
func (s *RedisStore) DecrPendingCount(ctx context.Context) error {
	// Use a Lua script to ensure we never go below zero.
	script := redis.NewScript(`
		local current = tonumber(redis.call('GET', KEYS[1]) or '0')
		if current > 0 then
			return redis.call('DECR', KEYS[1])
		end
		return 0
	`)
	if err := script.Run(ctx, s.client, []string{pendingCountKey}).Err(); err != nil {
		return fmt.Errorf("decr pending count: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Worker status (dashboard)
// ---------------------------------------------------------------------------

// GetWorkerStatuses scans all keys matching "worker:*" and returns each
// worker's hash fields.
func (s *RedisStore) GetWorkerStatuses(ctx context.Context) ([]map[string]string, error) {
	var workers []map[string]string
	var cursor uint64

	for {
		keys, nextCursor, err := s.client.Scan(ctx, cursor, workerKeyPattern, 100).Result()
		if err != nil {
			return nil, fmt.Errorf("scan worker keys: %w", err)
		}

		for _, key := range keys {
			fields, err := s.client.HGetAll(ctx, key).Result()
			if err != nil {
				return nil, fmt.Errorf("hgetall %s: %w", key, err)
			}
			if len(fields) > 0 {
				fields["worker_key"] = key
				workers = append(workers, fields)
			}
		}

		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}

	return workers, nil
}

// Close shuts down the Redis client.
func (s *RedisStore) Close() error {
	return s.client.Close()
}
