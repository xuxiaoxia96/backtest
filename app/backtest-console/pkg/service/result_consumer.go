package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"backtest-console/pkg/model"
	"backtest-console/pkg/queue"
	"backtest-console/pkg/store"
)

// resultMessage is the intermediate struct matching the JSON payload
// published by the Python backtest-engine to the results topic.
type resultMessage struct {
	TaskID         string           `json:"task_id"`
	Status         string           `json:"status"`
	Priority       int              `json:"priority"`
	ElapsedSeconds float64          `json:"elapsed_seconds"`
	Error          string           `json:"error"`
	Result         *json.RawMessage `json:"result"`
}

// ResultConsumer consumes backtest result messages from the queue and persists
// them to MongoDB and Redis.
type ResultConsumer struct {
	consumer queue.Consumer
	mongo    *store.MongoStore
	redis    *store.RedisStore
}

// NewResultConsumer creates a ResultConsumer backed by the given queue consumer
// and storage layers.
func NewResultConsumer(consumer queue.Consumer, mongo *store.MongoStore, redis *store.RedisStore) *ResultConsumer {
	return &ResultConsumer{
		consumer: consumer,
		mongo:    mongo,
		redis:    redis,
	}
}

// Start begins consuming from the results topic. It blocks until ctx is
// cancelled.
func (rc *ResultConsumer) Start(ctx context.Context) error {
	return rc.consumer.Subscribe(ctx, []string{queue.TopicResult}, rc.handleResult)
}

// handleResult processes a single result message from the queue.
func (rc *ResultConsumer) handleResult(ctx context.Context, msg queue.Message) error {
	var rm resultMessage
	if err := json.Unmarshal(msg.Payload, &rm); err != nil {
		return fmt.Errorf("unmarshal result message: %w", err)
	}

	if rm.TaskID == "" {
		return fmt.Errorf("result message missing task_id")
	}

	status := mapStatus(rm.Status)
	log.Printf("[ResultConsumer] task=%s status=%s", rm.TaskID, status)

	// Update task status in MongoDB.
	if err := rc.mongo.UpdateTaskStatus(ctx, rm.TaskID, status); err != nil {
		log.Printf("[ResultConsumer] failed to update mongo task status for %s: %v", rm.TaskID, err)
	}

	// Update Redis status cache.
	if err := rc.redis.SetTaskStatus(ctx, rm.TaskID, status, nil); err != nil {
		log.Printf("[ResultConsumer] failed to update redis status for %s: %v", rm.TaskID, err)
	}

	// For successful tasks, persist the result.
	if status == model.TaskStatusSuccess && rm.Result != nil {
		if err := rc.saveResult(ctx, &rm); err != nil {
			log.Printf("[ResultConsumer] failed to save result for %s: %v", rm.TaskID, err)
		}
	}

	// Decrement the pending task counter.
	if err := rc.redis.DecrPendingCount(ctx); err != nil {
		log.Printf("[ResultConsumer] failed to decr pending count for %s: %v", rm.TaskID, err)
	}

	return nil
}

// saveResult unmarshals the nested result object and persists it to MongoDB.
func (rc *ResultConsumer) saveResult(ctx context.Context, rm *resultMessage) error {
	var result model.BacktestResult
	if err := json.Unmarshal(*rm.Result, &result); err != nil {
		return fmt.Errorf("unmarshal result payload: %w", err)
	}

	result.TaskID = rm.TaskID
	result.Duration = int64(rm.ElapsedSeconds * 1000)
	result.CompletedAt = time.Now()

	return rc.mongo.SaveResult(ctx, &result)
}

// mapStatus converts a lowercase Python status string to the canonical
// uppercase Go constant.
func mapStatus(status string) string {
	switch strings.ToLower(status) {
	case "success", "completed":
		return model.TaskStatusSuccess
	case "failed":
		return model.TaskStatusFailed
	case "cancelled":
		return model.TaskStatusCancelled
	case "preempted":
		return model.TaskStatusPreempted
	default:
		return model.TaskStatusFailed
	}
}
