package handler

import (
	"context"

	"backtest-console/pkg/service"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/utils"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// StrategyHandler handles HTTP requests for strategy listing and detail retrieval.
type StrategyHandler struct {
	svc *service.StrategyService
}

// NewStrategyHandler creates a StrategyHandler backed by the given StrategyService.
func NewStrategyHandler(svc *service.StrategyService) *StrategyHandler {
	return &StrategyHandler{svc: svc}
}

// List handles GET /api/v1/strategies.
// It returns all available backtest strategies with their parameter schemas.
func (h *StrategyHandler) List(ctx context.Context, c *app.RequestContext) {
	strategies, err := h.svc.ListStrategies()
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "list strategies failed: " + err.Error()})
		return
	}

	c.JSON(consts.StatusOK, utils.H{
		"data":  strategies,
		"total": len(strategies),
	})
}

// Detail handles GET /api/v1/strategies/:name.
// It returns detailed info for the specified strategy, or 404 if not found.
func (h *StrategyHandler) Detail(ctx context.Context, c *app.RequestContext) {
	name := c.Param("name")
	if name == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "strategy name is required"})
		return
	}

	strategy, err := h.svc.GetStrategyDetail(name)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "get strategy failed: " + err.Error()})
		return
	}
	if strategy == nil {
		c.JSON(consts.StatusNotFound, utils.H{"error": "strategy not found: " + name})
		return
	}

	c.JSON(consts.StatusOK, utils.H{"data": strategy})
}
