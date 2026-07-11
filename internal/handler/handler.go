package handler

import (
	"errors"
	"log"
	"net/http"
	"strconv"

	"seckill/internal/model"
	"seckill/internal/service"

	"github.com/gin-gonic/gin"
)

// SecKillHandler 秒杀接口 Handler
type SecKillHandler struct {
	svc *service.SecKillService
}

func NewSecKillHandler(svc *service.SecKillService) *SecKillHandler {
	return &SecKillHandler{svc: svc}
}

// SecKill 秒杀接口 POST /api/seckill
// 这是压测的核心入口，每个请求进来都走这里
func (h *SecKillHandler) SecKill(c *gin.Context) {
	var req model.SecKillRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "message": "参数错误: " + err.Error()})
		return
	}

	resp, err := h.svc.SecKill(c.Request.Context(), req)

	// 根据业务错误类型返回不同状态码
	switch {
	case err == nil:
		c.JSON(http.StatusOK, gin.H{
			"code":    0,
			"message": resp.Message,
			"data":    resp,
		})
	case errors.Is(err, service.ErrRateLimit):
		c.JSON(http.StatusTooManyRequests, gin.H{
			"code":    429,
			"message": resp.Message,
		})
	case errors.Is(err, service.ErrSoldOut):
		c.JSON(http.StatusOK, gin.H{
			"code":    1001,
			"message": resp.Message,
		})
	case errors.Is(err, service.ErrAlreadyBought):
		c.JSON(http.StatusOK, gin.H{
			"code":    1002,
			"message": resp.Message,
		})
	default:
		log.Printf("[ERROR] 秒杀异常: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"code":    500,
			"message": "系统错误",
		})
	}
}

// Preload 预热库存 POST /api/preload
func (h *SecKillHandler) Preload(c *gin.Context) {
	productIDStr := c.Query("product_id")
	productID, err := strconv.ParseUint(productIDStr, 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "message": "product_id 无效"})
		return
	}

	if err := h.svc.PreloadStock(c.Request.Context(), uint(productID)); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"code": 500, "message": "预热失败: " + err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"code": 0, "message": "预热成功"})
}

// Stock 查询库存 GET /api/stock?product_id=1
func (h *SecKillHandler) Stock(c *gin.Context) {
	productIDStr := c.Query("product_id")
	productID, err := strconv.ParseUint(productIDStr, 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "message": "product_id 无效"})
		return
	}

	redisStock, _ := h.svc.GetRedisStock(c.Request.Context(), uint(productID))
	mysqlStock, _ := h.svc.GetMySQLStock(uint(productID))

	c.JSON(http.StatusOK, gin.H{
		"code":    0,
		"message": "ok",
		"data": gin.H{
			"redis_stock": redisStock,
			"mysql_stock": mysqlStock,
		},
	})
}

// Health 健康检查
func (h *SecKillHandler) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}
