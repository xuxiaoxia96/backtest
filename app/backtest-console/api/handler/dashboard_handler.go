package handler

import (
	"context"
	"strconv"

	"backtest-console/pkg/service"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/utils"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// DashboardHandler handles HTTP requests for the dashboard overview, worker
// status, and recent tasks endpoints.
type DashboardHandler struct {
	svc *service.DashboardService
}

// NewDashboardHandler creates a DashboardHandler backed by the given DashboardService.
func NewDashboardHandler(svc *service.DashboardService) *DashboardHandler {
	return &DashboardHandler{svc: svc}
}

// Overview handles GET /api/v1/dashboard/overview.
// It returns aggregated task statistics including counts by status, success rate,
// average duration, and today's new task count.
func (h *DashboardHandler) Overview(ctx context.Context, c *app.RequestContext) {
	overview, err := h.svc.GetOverview(ctx)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "get overview failed: " + err.Error()})
		return
	}

	c.JSON(consts.StatusOK, utils.H{"data": overview})
}

// Workers handles GET /api/v1/dashboard/workers.
// It returns the current status of all registered workers from Redis.
func (h *DashboardHandler) Workers(ctx context.Context, c *app.RequestContext) {
	workerStatus, err := h.svc.GetWorkerStatus(ctx)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "get worker status failed: " + err.Error()})
		return
	}

	c.JSON(consts.StatusOK, utils.H{"data": workerStatus})
}

// RecentTasks handles GET /api/v1/dashboard/tasks.
// It accepts an optional ?limit=N query parameter (default 20) and returns the
// most recently created tasks, with live progress overlaid for running tasks.
func (h *DashboardHandler) RecentTasks(ctx context.Context, c *app.RequestContext) {
	limit := 20

	if limitStr := c.Query("limit"); limitStr != "" {
		if parsed, err := strconv.Atoi(limitStr); err == nil && parsed > 0 {
			limit = parsed
		}
	}

	// Cap the limit to a reasonable maximum to prevent abuse.
	if limit > 100 {
		limit = 100
	}

	tasks, err := h.svc.GetRecentTasks(ctx, limit)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "get recent tasks failed: " + err.Error()})
		return
	}

	c.JSON(consts.StatusOK, utils.H{
		"data":  tasks,
		"total": len(tasks),
	})
}
