package service

import (
	"context"
	"fmt"

	"backtest-console/pkg/model"
	"backtest-console/pkg/store"
)

// DashboardService provides aggregated statistics for the console dashboard,
// combining data from MongoDB (task stats, recent tasks) and Redis (worker status).
type DashboardService struct {
	mongo *store.MongoStore
	redis *store.RedisStore
}

// NewDashboardService creates a DashboardService backed by the given MongoDB
// and Redis stores.
func NewDashboardService(mongo *store.MongoStore, redis *store.RedisStore) *DashboardService {
	return &DashboardService{
		mongo: mongo,
		redis: redis,
	}
}

// OverviewResponse wraps aggregated task statistics for the dashboard overview.
type OverviewResponse struct {
	Stats *store.TaskStats `json:"stats"`
}

// GetOverview returns aggregated task statistics including counts by status,
// success rate, average duration, and today's new task count.
func (s *DashboardService) GetOverview(ctx context.Context) (*OverviewResponse, error) {
	stats, err := s.mongo.GetTaskStats(ctx)
	if err != nil {
		return nil, fmt.Errorf("get task stats: %w", err)
	}

	return &OverviewResponse{
		Stats: stats,
	}, nil
}

// WorkerStatusResponse contains the list of worker statuses along with summary counts.
type WorkerStatusResponse struct {
	Workers []map[string]string `json:"workers"`
	Total   int                 `json:"total"`
	Running int                 `json:"running"`
	Idle    int                 `json:"idle"`
}

// GetWorkerStatus returns current worker states from Redis. Each worker is
// represented as a hash with fields such as "status", "worker_key", etc.
// Workers with status "running" are counted separately from idle ones.
func (s *DashboardService) GetWorkerStatus(ctx context.Context) (*WorkerStatusResponse, error) {
	workers, err := s.redis.GetWorkerStatuses(ctx)
	if err != nil {
		return nil, fmt.Errorf("get worker statuses: %w", err)
	}

	// Ensure we never return nil for the workers slice.
	if workers == nil {
		workers = make([]map[string]string, 0)
	}

	total := len(workers)
	running := 0
	idle := 0

	for _, w := range workers {
		status := w["status"]
		switch status {
		case "running", "RUNNING":
			running++
		default:
			idle++
		}
	}

	return &WorkerStatusResponse{
		Workers: workers,
		Total:   total,
		Running: running,
		Idle:    idle,
	}, nil
}

// GetRecentTasks returns the most recently created tasks for the dashboard task
// board. For tasks with RUNNING status, it overlays live progress information
// from Redis when available.
func (s *DashboardService) GetRecentTasks(ctx context.Context, limit int) ([]*model.Task, error) {
	if limit <= 0 {
		limit = 20
	}

	tasks, err := s.mongo.GetRecentTasks(ctx, limit)
	if err != nil {
		return nil, fmt.Errorf("get recent tasks: %w", err)
	}

	// For RUNNING tasks, overlay real-time progress from Redis.
	for _, task := range tasks {
		if task.Status != model.TaskStatusRunning {
			continue
		}

		redisStatus, err := s.redis.GetTaskStatus(ctx, task.ID)
		if err != nil {
			// Log but don't fail the whole request for a Redis lookup error.
			continue
		}

		if len(redisStatus) == 0 {
			continue
		}

		// Overlay progress fields if present in Redis.
		if currentStr, ok := redisStatus["progress_current"]; ok {
			if current, err := parseIntSafe(currentStr); err == nil {
				task.Progress.Current = current
			}
		}
		if totalStr, ok := redisStatus["progress_total"]; ok {
			if total, err := parseIntSafe(totalStr); err == nil {
				task.Progress.Total = total
			}
		}
		if percentStr, ok := redisStatus["progress_percent"]; ok {
			if percent, err := parseFloatSafe(percentStr); err == nil {
				task.Progress.Percent = percent
			}
		}
	}

	return tasks, nil
}

// parseIntSafe converts a string to int, returning an error on failure.
func parseIntSafe(s string) (int, error) {
	var n int
	_, err := fmt.Sscanf(s, "%d", &n)
	return n, err
}

// parseFloatSafe converts a string to float64, returning an error on failure.
func parseFloatSafe(s string) (float64, error) {
	var f float64
	_, err := fmt.Sscanf(s, "%f", &f)
	return f, err
}
