package model

import (
	"time"

	"github.com/google/uuid"
)

// Task status constants.
const (
	TaskStatusPending   = "PENDING"
	TaskStatusRunning   = "RUNNING"
	TaskStatusSuccess   = "SUCCESS"
	TaskStatusFailed    = "FAILED"
	TaskStatusPreempted = "PREEMPTED"
	TaskStatusCancelled = "CANCELLED"
)

// Task represents a single backtest task persisted in the database.
type Task struct {
	ID        string        `json:"id" bson:"_id"`
	BatchID   string        `json:"batch_id" bson:"batch_id"`
	Status    string        `json:"status" bson:"status"`
	Priority  int           `json:"priority" bson:"priority"` // 1 (highest) - 10 (lowest)
	Config    TaskConfig    `json:"config" bson:"config"`
	Progress  TaskProgress  `json:"progress" bson:"progress"`
	Result    *BacktestResult `json:"result,omitempty" bson:"result,omitempty"`
	CreatedAt time.Time     `json:"created_at" bson:"created_at"`
	UpdatedAt time.Time     `json:"updated_at" bson:"updated_at"`
}

// TaskConfig holds the parameters that define a backtest run.
type TaskConfig struct {
	Codes          []string       `json:"codes" bson:"codes"`
	StartDate      string         `json:"start_date" bson:"start_date"`
	EndDate        string         `json:"end_date" bson:"end_date"`
	Strategy       string         `json:"strategy" bson:"strategy"`
	StrategyParams map[string]any `json:"strategy_params" bson:"strategy_params"`
	InitCash       float64        `json:"init_cash" bson:"init_cash"`
}

// TaskMessage is the payload published to the message queue for worker consumption.
type TaskMessage struct {
	TaskID     string        `json:"task_id"`
	Priority   int           `json:"priority"`
	Config     TaskConfig    `json:"config"`
	Checkpoint *TaskProgress `json:"checkpoint,omitempty"`
}

// TaskProgress tracks the execution progress of a running task.
type TaskProgress struct {
	Current int     `json:"current" bson:"current"`
	Total   int     `json:"total" bson:"total"`
	Percent float64 `json:"percent" bson:"percent"`
}

// NewTask creates a new Task with a generated UUID, PENDING status, and timestamps set to now.
func NewTask(batchID string, priority int, cfg TaskConfig) Task {
	now := time.Now()
	return Task{
		ID:        uuid.New().String(),
		BatchID:   batchID,
		Status:    TaskStatusPending,
		Priority:  priority,
		Config:    cfg,
		Progress:  TaskProgress{},
		Result:    nil,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

// SubmitTaskRequest is the JSON body for submitting a single backtest task.
type SubmitTaskRequest struct {
	Priority       int            `json:"priority"`
	Codes          []string       `json:"codes"`
	StartDate      string         `json:"start_date"`
	EndDate        string         `json:"end_date"`
	Strategy       string         `json:"strategy"`
	StrategyParams map[string]any `json:"strategy_params"`
	InitCash       float64        `json:"init_cash"`
}

// SubmitTaskResponse is the JSON response after a single task submission.
type SubmitTaskResponse struct {
	TaskID  string `json:"task_id"`
	BatchID string `json:"batch_id"`
	Status  string `json:"status"`
}

// BatchSubmitRequest allows submitting multiple backtest tasks in a single call.
type BatchSubmitRequest struct {
	Priority int          `json:"priority"`
	Tasks    []TaskConfig `json:"tasks"`
}

// BatchSubmitResponse returns summary information for a batch submission.
type BatchSubmitResponse struct {
	BatchID  string   `json:"batch_id"`
	TaskIDs  []string `json:"task_ids"`
	Total    int      `json:"total"`
	Status   string   `json:"status"`
}
