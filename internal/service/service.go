package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"seckill/internal/limiter"
	"seckill/internal/lock"
	"seckill/internal/model"
	"seckill/internal/mq"

	"github.com/go-redis/redis/v8"
	"gorm.io/gorm"
)

// 业务错误码
var (
	ErrNotStarted       = errors.New("秒杀尚未开始")
	ErrAlreadyEnded     = errors.New("秒杀已结束")
	ErrSoldOut          = errors.New("商品已售罄")
	ErrRateLimit        = errors.New("系统繁忙，请稍后再试")
	ErrAlreadyBought    = errors.New("您已抢购过该商品")
	ErrLockFailed       = errors.New("抢购失败，请重试")
	ErrDeductFailed     = errors.New("库存扣减失败")
	ErrMQFull           = errors.New("下单队列已满，请稍后再试")
)

// SecKillService 秒杀核心服务
type SecKillService struct {
	db      *gorm.DB
	redis   *redis.Client
	limiter *limiter.TokenBucket  // 全局限流
	lock    *lock.RedisLock       // 分布式锁
	mq      *mq.OrderMQ           // 异步下单
}

// NewSecKillService 创建秒杀服务
func NewSecKillService(db *gorm.DB, redisClient *redis.Client, rate float64, mqBufferSize int, mqWorkerNum int) *SecKillService {
	return &SecKillService{
		db:      db,
		redis:   redisClient,
		limiter: limiter.NewTokenBucket(rate, rate*2), // 容量是速率的 2 倍，应对突发
		lock:    lock.NewRedisLock(redisClient),
		mq:      mq.NewOrderMQ(db, mqBufferSize, mqWorkerNum),
	}
}

// SecKill 执行秒杀（核心流程）
func (s *SecKillService) SecKill(ctx context.Context, req model.SecKillRequest) (*model.SecKillResponse, error) {
	// ========== 第一层：全局令牌桶限流 ==========
	if !s.limiter.Allow() {
		return &model.SecKillResponse{Success: false, Message: ErrRateLimit.Error()}, ErrRateLimit
	}

	// ========== 第二层：校验商品和时间 ==========
	product, err := s.getProduct(req.ProductID)
	if err != nil {
		return &model.SecKillResponse{Success: false, Message: "商品不存在"}, err
	}

	now := time.Now()
	if now.Before(product.StartTime) {
		return &model.SecKillResponse{Success: false, Message: ErrNotStarted.Error()}, ErrNotStarted
	}
	if now.After(product.EndTime) {
		return &model.SecKillResponse{Success: false, Message: ErrAlreadyEnded.Error()}, ErrAlreadyEnded
	}

	// ========== 第三层：Redis 预减库存（原子操作，速度快） ==========
	stockKey := fmt.Sprintf("seckill:stock:%d", req.ProductID)
	stock, err := s.redis.Decr(ctx, stockKey).Result()
	if err != nil {
		return &model.SecKillResponse{Success: false, Message: "系统错误"}, err
	}
	if stock < 0 {
		// 库存不够了，把减掉的加回来
		s.redis.Incr(ctx, stockKey)
		return &model.SecKillResponse{Success: false, Message: ErrSoldOut.Error()}, ErrSoldOut
	}

	// ========== 第四层：防重复下单 ==========
	boughtKey := fmt.Sprintf("seckill:bought:%d:%d", req.ProductID, req.UserID)
	bought, _ := s.redis.Exists(ctx, boughtKey).Result()
	if bought > 0 {
		// 已经抢过了，把库存补回来
		s.redis.Incr(ctx, stockKey)
		return &model.SecKillResponse{Success: false, Message: ErrAlreadyBought.Error()}, ErrAlreadyBought
	}

	// ========== 第五层：分布式锁（防止超卖的最后防线） ==========
	lockKey := fmt.Sprintf("order:%d:%d", req.ProductID, req.UserID)
	lockValue := fmt.Sprintf("%d-%d-%d", req.ProductID, req.UserID, time.Now().UnixNano())
	locked, err := s.lock.TryLock(ctx, lockKey, lockValue, 5*time.Second)
	if err != nil || !locked {
		s.redis.Incr(ctx, stockKey)
		return &model.SecKillResponse{Success: false, Message: ErrLockFailed.Error()}, ErrLockFailed
	}
	defer s.lock.Unlock(ctx, lockKey, lockValue)

	// ========== 第六层：MySQL 乐观锁扣减库存（最终兜底） ==========
	result := s.db.Model(&model.Product{}).
		Where("id = ? AND stock > 0", req.ProductID).
		UpdateColumn("stock", gorm.Expr("stock - 1"))
	if result.RowsAffected == 0 {
		s.redis.Incr(ctx, stockKey)
		return &model.SecKillResponse{Success: false, Message: ErrSoldOut.Error()}, ErrSoldOut
	}

	// ========== 第七层：标记已购买 + 异步下单 ==========
	s.redis.Set(ctx, boughtKey, "1", 24*time.Hour)

	// 异步写入订单（通过 channel 消息队列）
	msg := model.AsyncOrderMsg{
		UserID:    req.UserID,
		ProductID: req.ProductID,
		Amount:    product.Price,
	}
	if !s.mq.Publish(msg) {
		log.Printf("[WARN] 下单消息队列已满，user=%d product=%d", req.UserID, req.ProductID)
		// 队列满了也不要紧，库存已经扣了，后续可以补偿
	}

	return &model.SecKillResponse{
		Success: true,
		Message: "抢购成功，订单处理中",
	}, nil
}

// getProduct 从数据库获取商品信息
func (s *SecKillService) getProduct(productID uint) (*model.Product, error) {
	var product model.Product
	err := s.db.First(&product, productID).Error
	return &product, err
}

// PreloadStock 秒杀预热：把商品库存加载到 Redis
func (s *SecKillService) PreloadStock(ctx context.Context, productID uint) error {
	var product model.Product
	if err := s.db.First(&product, productID).Error; err != nil {
		return err
	}

	stockKey := fmt.Sprintf("seckill:stock:%d", productID)
	return s.redis.Set(ctx, stockKey, product.Stock, 0).Err()
}

// GetRedisStock 查看 Redis 中剩余库存
func (s *SecKillService) GetRedisStock(ctx context.Context, productID uint) (int64, error) {
	stockKey := fmt.Sprintf("seckill:stock:%d", productID)
	return s.redis.Get(ctx, stockKey).Int64()
}

// GetMySQLStock 查看 MySQL 中剩余库存
func (s *SecKillService) GetMySQLStock(productID uint) (int, error) {
	var product model.Product
	err := s.db.Select("stock").First(&product, productID).Error
	return product.Stock, err
}

// Shutdown 优雅关闭
func (s *SecKillService) Shutdown() {
	s.mq.Shutdown()
}
