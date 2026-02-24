package handler

import (
	"context"

	"backtest-console/pkg/service"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/utils"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// DataHandler handles HTTP requests for market data management (upload, convert,
// list, detail, delete).
type DataHandler struct {
	svc *service.DataService
}

// NewDataHandler creates a DataHandler backed by the given DataService.
func NewDataHandler(svc *service.DataService) *DataHandler {
	return &DataHandler{svc: svc}
}

// Upload handles POST /api/v1/data/upload.
// It expects a multipart form with a "code" field and a "file" field containing
// the CSV data to upload.
func (h *DataHandler) Upload(ctx context.Context, c *app.RequestContext) {
	code := string(c.FormValue("code"))
	if code == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "code is required"})
		return
	}

	fileHeader, err := c.FormFile("file")
	if err != nil {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "file is required: " + err.Error()})
		return
	}

	file, err := fileHeader.Open()
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "failed to open uploaded file: " + err.Error()})
		return
	}
	defer file.Close()

	meta, err := h.svc.UploadCSV(ctx, code, file)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "upload failed: " + err.Error()})
		return
	}

	c.JSON(consts.StatusCreated, utils.H{
		"message": "upload successful",
		"data":    meta,
	})
}

// convertRequest is the JSON body for the Convert endpoint.
type convertRequest struct {
	Code string `json:"code"`
}

// Convert handles POST /api/v1/data/convert.
// It expects a JSON body with a "code" field indicating which symbol's CSV to
// convert to Parquet format.
func (h *DataHandler) Convert(ctx context.Context, c *app.RequestContext) {
	var req convertRequest
	if err := c.Bind(&req); err != nil {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "invalid request body: " + err.Error()})
		return
	}
	if req.Code == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "code is required"})
		return
	}

	meta, err := h.svc.ConvertToParquet(ctx, req.Code)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "convert failed: " + err.Error()})
		return
	}

	c.JSON(consts.StatusOK, utils.H{
		"message": "conversion completed",
		"data":    meta,
	})
}

// ListSymbols handles GET /api/v1/data/symbols.
// It returns all available data symbols from MongoDB.
func (h *DataHandler) ListSymbols(ctx context.Context, c *app.RequestContext) {
	metas, err := h.svc.ListSymbols(ctx)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "list symbols failed: " + err.Error()})
		return
	}

	c.JSON(consts.StatusOK, utils.H{
		"data":  metas,
		"total": len(metas),
	})
}

// GetSymbolDetail handles GET /api/v1/data/symbols/:code.
// It returns detailed metadata for the requested symbol, or 404 if not found.
func (h *DataHandler) GetSymbolDetail(ctx context.Context, c *app.RequestContext) {
	code := c.Param("code")
	if code == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "code is required"})
		return
	}

	meta, err := h.svc.GetSymbolDetail(ctx, code)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "get symbol failed: " + err.Error()})
		return
	}
	if meta == nil {
		c.JSON(consts.StatusNotFound, utils.H{"error": "symbol not found: " + code})
		return
	}

	c.JSON(consts.StatusOK, utils.H{"data": meta})
}

// DeleteSymbol handles DELETE /api/v1/data/symbols/:code.
// It removes the data file(s) and MongoDB metadata for the specified symbol.
func (h *DataHandler) DeleteSymbol(ctx context.Context, c *app.RequestContext) {
	code := c.Param("code")
	if code == "" {
		c.JSON(consts.StatusBadRequest, utils.H{"error": "code is required"})
		return
	}

	if err := h.svc.DeleteSymbol(ctx, code); err != nil {
		// Check if it is a "not found" error.
		if isNotFoundError(err) {
			c.JSON(consts.StatusNotFound, utils.H{"error": "symbol not found: " + code})
			return
		}
		c.JSON(consts.StatusInternalServerError, utils.H{"error": "delete symbol failed: " + err.Error()})
		return
	}

	c.JSON(consts.StatusOK, utils.H{"message": "symbol deleted: " + code})
}
