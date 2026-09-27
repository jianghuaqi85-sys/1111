package handler

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"order-system/internal/repository"
)

// DLQHandler 死信队列管理后台处理器
type DLQHandler struct {
	dlqRepo repository.DLQRepository
}

func NewDLQHandler(dlqRepo repository.DLQRepository) *DLQHandler {
	return &DLQHandler{dlqRepo: dlqRepo}
}

// ListDLQRecords 分页查询死信补偿记录
func (h *DLQHandler) ListDLQRecords(c *gin.Context) {
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "20"))
	status := c.Query("status")

	if page < 1 {
		page = 1
	}
	if limit < 1 || limit > 100 {
		limit = 20
	}

	records, total, err := h.dlqRepo.FindAll(page, limit, status)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to query DLQ records"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"data": records,
		"meta": gin.H{
			"total": total,
			"page":  page,
			"limit": limit,
		},
	})
}

// GetDLQRecord 获取单条死信详情
func (h *DLQHandler) GetDLQRecord(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 32)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid record id"})
		return
	}

	record, err := h.dlqRepo.FindByID(uint(id))
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "DLQ record not found"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"data": record})
}

// ReplayRecord 手动重试或关闭死信记录
func (h *DLQHandler) ReplayRecord(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 32)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid record id"})
		return
	}

	record, err := h.dlqRepo.FindByID(uint(id))
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "DLQ record not found"})
		return
	}

	var req struct {
		Action string `json:"action"` // "retry" 或 "close"
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "action required (retry or close)"})
		return
	}

	if req.Action == "close" {
		if err := h.dlqRepo.UpdateStatus(uint(id), "manual_closed", "closed by admin"); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to close record"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"message": "record closed"})
		return
	}

	if req.Action == "retry" {
		if err := h.dlqRepo.UpdateStatus(uint(id), "replayed", "replayed by admin"); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to mark as replayed"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"message": "record marked as replayed", "record": record})
		return
	}

	c.JSON(http.StatusBadRequest, gin.H{"error": "invalid action"})
}
