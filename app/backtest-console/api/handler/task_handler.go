package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/utils"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/google/uuid"

	"backtest-console/pkg/model"
	"backtest-console/pkg/queue"
	"backtest-console/pkg/store"
)

// TaskHandler implements the HTTP handlers for backtest task management.
type TaskHandler struct {
	mongo      *store.MongoStore
	redis      *store.RedisStore
	producer   queue.Producer
	maxPending int
}

// NewTaskHandler creates a TaskHandler with the given dependencies.
func NewTaskHandler(mongo *store.MongoStore, redis *store.RedisStore, producer queue.Producer, maxPending int) *TaskHandler {
	if maxPending <= 0 {
		maxPending = 200
	}
	return &TaskHandler{
		mongo:      mongo,
		redis:      redis,
		producer:   producer,
		maxPending: maxPending,
	}
}

// SubmitTask handles POST /api/v1/tasks -- submit a single backtest task.
func (h *TaskHandler) SubmitTask(ctx context.Context, c *app.RequestContext) {
	var req model.SubmitTaskRequest
	if err := c.BindAndValidate(&req); err != nil {
		c.JSON(consts.StatusBadRequest, utils.H{"error": fmt.Sprintf("invalid request body: %v", err)})
		return
	}

	// Validate required fields.
	if len(req.Codes) == 0 {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "codes must not be empty"})
		return
	}
	if req.StartDate == "" || req.EndDate == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "start_date and end_date are required"})
		return
	}
	if req.Strategy == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "strategy is required"})
		return
	}

	// Check queue depth.
	pendingCount, err := h.redis.GetPendingTaskCount(ctx)
	if err != nil {
		log.Printf("warning: failed to get pending count: %v", err)
		// Continue -- non-fatal.
	} else if pendingCount >= int64(h.maxPending) {
		c.JSON(consts.StatusTooManyRequests, utils.H{
			"error":   "too many pending tasks",
			"pending": pendingCount,
			"limit":   h.maxPending,
		})
		return
	}

	// Build task.
	priority := req.Priority
	if priority < 1 || priority > 10 {
		priority = 5
	}
	cfg := model.TaskConfig{
		Codes:          req.Codes,
		StartDate:      req.StartDate,
		EndDate:        req.EndDate,
		Strategy:       req.Strategy,
		StrategyParams: req.StrategyParams,
		InitCash:       req.InitCash,
	}
	if cfg.InitCash <= 0 {
		cfg.InitCash = 1_000_000
	}

	task := model.NewTask("", priority, cfg)

	// Persist to MongoDB.
	if err = h.mongo.CreateTask(ctx, &task); err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to save task: %v", err)})
		return
	}

	// Build queue message and publish.
	msg := model.TaskMessage{
		TaskID:   task.ID,
		Priority: task.Priority,
		Config:   task.Config,
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "failed to marshal task message"})
		return
	}

	if err = h.producer.Publish(ctx, payload, queue.WithKey(task.ID), queue.WithPriority(task.Priority)); err != nil {
		// Roll back: mark task as FAILED so it does not appear stuck in PENDING.
		_ = h.mongo.UpdateTaskStatus(ctx, task.ID, model.TaskStatusFailed)
		c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to publish task: %v", err)})
		return
	}

	// Update Redis caches.
	_ = h.redis.IncrPendingCount(ctx)
	_ = h.redis.SetTaskStatus(ctx, task.ID, model.TaskStatusPending, map[string]any{
		"priority": task.Priority,
	})

	c.JSON(consts.StatusCreated, model.SubmitTaskResponse{
		TaskID:  task.ID,
		BatchID: task.BatchID,
		Status:  task.Status,
	})
}

// GetTask handles GET /api/v1/tasks/:id -- retrieve a single task.
func (h *TaskHandler) GetTask(ctx context.Context, c *app.RequestContext) {
	id := c.Param("id")
	if id == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "task id is required"})
		return
	}

	task, err := h.mongo.GetTask(ctx, id)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to get task: %v", err)})
		return
	}
	if task == nil {
		c.JSON(consts.StatusNotFound, utils.H{"error": "task not found"})
		return
	}

	// Overlay live progress from Redis when the task is RUNNING.
	if task.Status == model.TaskStatusRunning {
		redisFields, err := h.redis.GetTaskStatus(ctx, id)
		if err == nil && len(redisFields) > 0 {
			if cur, ok := redisFields["progress_current"]; ok {
				if v, e := strconv.Atoi(cur); e == nil {
					task.Progress.Current = v
				}
			}
			if tot, ok := redisFields["progress_total"]; ok {
				if v, e := strconv.Atoi(tot); e == nil {
					task.Progress.Total = v
				}
			}
			if pct, ok := redisFields["progress_percent"]; ok {
				if v, e := strconv.ParseFloat(pct, 64); e == nil {
					task.Progress.Percent = v
				}
			}
		}
	}

	// Attach result if the task succeeded.
	if task.Status == model.TaskStatusSuccess {
		result, err := h.mongo.GetResult(ctx, id)
		if err == nil && result != nil {
			task.Result = result
		}
	}

	c.JSON(consts.StatusOK, task)
}

// ListTasks handles GET /api/v1/tasks -- list tasks with optional filters.
func (h *TaskHandler) ListTasks(ctx context.Context, c *app.RequestContext) {
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}

	filter := store.TaskFilter{
		Status:   c.DefaultQuery("status", ""),
		BatchID:  c.DefaultQuery("batch_id", ""),
		Page:     page,
		PageSize: pageSize,
	}

	tasks, total, err := h.mongo.ListTasks(ctx, filter)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to list tasks: %v", err)})
		return
	}

	c.JSON(consts.StatusOK, utils.H{
		"tasks":     tasks,
		"total":     total,
		"page":      page,
		"page_size": pageSize,
	})
}

// GetEquityCurve handles GET /api/v1/tasks/:id/equity -- return the equity curve.
func (h *TaskHandler) GetEquityCurve(ctx context.Context, c *app.RequestContext) {
	id := c.Param("id")
	if id == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "task id is required"})
		return
	}

	result, err := h.mongo.GetResult(ctx, id)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to get result: %v", err)})
		return
	}
	if result == nil {
		c.JSON(consts.StatusNotFound, utils.H{"error": "result not found for this task"})
		return
	}

	c.JSON(consts.StatusOK, utils.H{
		"task_id":      id,
		"equity_curve": result.EquityCurve,
	})
}

// CancelTask handles DELETE /api/v1/tasks/:id -- cancel a pending or running task.
func (h *TaskHandler) CancelTask(ctx context.Context, c *app.RequestContext) {
	id := c.Param("id")
	if id == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "task id is required"})
		return
	}

	task, err := h.mongo.GetTask(ctx, id)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to get task: %v", err)})
		return
	}
	if task == nil {
		c.JSON(consts.StatusNotFound, utils.H{"error": "task not found"})
		return
	}

	switch task.Status {
	case model.TaskStatusPending:
		if err = h.mongo.UpdateTaskStatus(ctx, id, model.TaskStatusCancelled); err != nil {
			c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to cancel task: %v", err)})
			return
		}
		_ = h.redis.DecrPendingCount(ctx)
		_ = h.redis.SetTaskStatus(ctx, id, model.TaskStatusCancelled, nil)
		c.JSON(consts.StatusOK, utils.H{"task_id": id, "status": model.TaskStatusCancelled})

	case model.TaskStatusRunning:
		// Publish a cancellation message to the dedicated cancel topic.
		cancelMsg, _ := json.Marshal(utils.H{"task_id": id, "cancelled_by": "user"})
		if err = h.producer.Publish(ctx, cancelMsg, queue.WithKey(id), queue.WithTopic(queue.TopicCancel)); err != nil {
			log.Printf("warning: failed to publish cancel message: %v", err)
		}
		if err = h.mongo.UpdateTaskStatus(ctx, id, model.TaskStatusCancelled); err != nil {
			c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to update task status: %v", err)})
			return
		}
		_ = h.redis.SetTaskStatus(ctx, id, model.TaskStatusCancelled, nil)
		c.JSON(consts.StatusOK, utils.H{"task_id": id, "status": model.TaskStatusCancelled})

	case model.TaskStatusSuccess, model.TaskStatusFailed, model.TaskStatusCancelled, model.TaskStatusPreempted:
		c.JSON(consts.StatusConflict, utils.H{
			"error":  "task is already in a terminal state",
			"status": task.Status,
		})

	default:
		c.JSON(consts.StatusConflict, utils.H{
			"error":  "cannot cancel task in current state",
			"status": task.Status,
		})
	}
}

// BatchSubmit handles POST /api/v1/tasks/batch -- submit multiple tasks.
func (h *TaskHandler) BatchSubmit(ctx context.Context, c *app.RequestContext) {
	var req model.BatchSubmitRequest
	if err := c.BindAndValidate(&req); err != nil {
		c.JSON(consts.StatusBadRequest, utils.H{"error": fmt.Sprintf("invalid request body: %v", err)})
		return
	}

	if len(req.Tasks) == 0 {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "tasks list must not be empty"})
		return
	}

	// Check pending depth for the whole batch.
	pendingCount, err := h.redis.GetPendingTaskCount(ctx)
	if err != nil {
		log.Printf("warning: failed to get pending count: %v", err)
	} else if pendingCount+int64(len(req.Tasks)) > int64(h.maxPending) {
		c.JSON(consts.StatusTooManyRequests, utils.H{
			"error":         "batch would exceed max pending tasks",
			"pending":       pendingCount,
			"batch_size":    len(req.Tasks),
			"limit":         h.maxPending,
			"available":     int64(h.maxPending) - pendingCount,
		})
		return
	}

	priority := req.Priority
	if priority < 1 || priority > 10 {
		priority = 5
	}

	batchID := uuid.New().String()
	taskIDs := make([]string, 0, len(req.Tasks))

	for _, cfg := range req.Tasks {
		if cfg.InitCash <= 0 {
			cfg.InitCash = 1_000_000
		}

		task := model.NewTask(batchID, priority, cfg)

		if err = h.mongo.CreateTask(ctx, &task); err != nil {
			c.JSON(consts.StatusInternalServerError, utils.H{
				"error":           fmt.Sprintf("failed to save task: %v", err),
				"submitted_so_far": taskIDs,
			})
			return
		}

		msg := model.TaskMessage{
			TaskID:   task.ID,
			Priority: task.Priority,
			Config:   task.Config,
		}
		payload, err := json.Marshal(msg)
		if err != nil {
			c.JSON(consts.StatusInternalServerError, utils.H{"error": "failed to marshal task message"})
			return
		}

		if err = h.producer.Publish(ctx, payload, queue.WithKey(task.ID), queue.WithPriority(task.Priority)); err != nil {
			_ = h.mongo.UpdateTaskStatus(ctx, task.ID, model.TaskStatusFailed)
			c.JSON(consts.StatusInternalServerError, utils.H{
				"error":           fmt.Sprintf("failed to publish task: %v", err),
				"submitted_so_far": taskIDs,
			})
			return
		}

		_ = h.redis.IncrPendingCount(ctx)
		_ = h.redis.SetTaskStatus(ctx, task.ID, model.TaskStatusPending, map[string]any{
			"priority": task.Priority,
			"batch_id": batchID,
		})

		taskIDs = append(taskIDs, task.ID)
	}

	c.JSON(consts.StatusCreated, model.BatchSubmitResponse{
		BatchID: batchID,
		TaskIDs: taskIDs,
		Total:   len(taskIDs),
		Status:  "submitted",
	})
}

// GetBatchStatus handles GET /api/v1/tasks/batch/:id -- return summary for a batch.
func (h *TaskHandler) GetBatchStatus(ctx context.Context, c *app.RequestContext) {
	batchID := c.Param("id")
	if batchID == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "batch id is required"})
		return
	}

	filter := store.TaskFilter{
		BatchID:  batchID,
		Page:     1,
		PageSize: 10000, // retrieve all tasks in the batch
	}

	tasks, total, err := h.mongo.ListTasks(ctx, filter)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": fmt.Sprintf("failed to list batch tasks: %v", err)})
		return
	}
	if total == 0 {
		c.JSON(consts.StatusNotFound, utils.H{"error": "batch not found"})
		return
	}

	var pending, running, success, failed, cancelled int64
	for _, t := range tasks {
		switch t.Status {
		case model.TaskStatusPending:
			pending++
		case model.TaskStatusRunning:
			running++
		case model.TaskStatusSuccess:
			success++
		case model.TaskStatusFailed:
			failed++
		case model.TaskStatusCancelled, model.TaskStatusPreempted:
			cancelled++
		}
	}

	status := "running"
	if pending == 0 && running == 0 {
		if failed > 0 {
			status = "completed_with_errors"
		} else {
			status = "completed"
		}
	} else if running == 0 && pending > 0 {
		status = "pending"
	}

	c.JSON(consts.StatusOK, utils.H{
		"batch_id":  batchID,
		"total":     total,
		"pending":   pending,
		"running":   running,
		"success":   success,
		"failed":    failed,
		"cancelled": cancelled,
		"status":    status,
	})
}
