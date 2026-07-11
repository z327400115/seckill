package limiter

import (
	"sync"
	"time"
)

// TokenBucket 令牌桶限流器
// 原理：以固定速率往桶里放令牌，请求先拿令牌，拿不到就拒绝
type TokenBucket struct {
	rate       float64    // 每秒放多少个令牌
	capacity   float64    // 桶最多装多少令牌
	tokens     float64    // 当前令牌数
	lastTime   time.Time  // 上次放令牌的时间
	mu         sync.Mutex
}

// NewTokenBucket 创建令牌桶
// rate: 每秒生成令牌数
// capacity: 桶容量
func NewTokenBucket(rate, capacity float64) *TokenBucket {
	return &TokenBucket{
		rate:     rate,
		capacity: capacity,
		tokens:   capacity, // 初始满桶
		lastTime: time.Now(),
	}
}

// Allow 尝试获取一个令牌，返回是否获取成功
func (tb *TokenBucket) Allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	// 计算从上次到现在应该新增多少令牌
	now := time.Now()
	elapsed := now.Sub(tb.lastTime).Seconds()
	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.capacity {
		tb.tokens = tb.capacity
	}
	tb.lastTime = now

	// 尝试拿走一个令牌
	if tb.tokens >= 1 {
		tb.tokens -= 1
		return true
	}
	return false
}

// LeakyBucket 漏桶限流器
// 请求先进桶，以固定速率流出（处理），桶满了就拒绝
type LeakyBucket struct {
	rate     float64   // 每秒处理多少个请求
	capacity int       // 桶容量
	queue    chan struct{}
}

// NewLeakyBucket 创建漏桶
func NewLeakyBucket(rate float64, capacity int) *LeakyBucket {
	lb := &LeakyBucket{
		rate:     rate,
		capacity: capacity,
		queue:    make(chan struct{}, capacity),
	}

	// 启动一个 goroutine 以固定速率从桶里"漏出"请求
	go func() {
		ticker := time.NewTicker(time.Duration(1.0 / rate * float64(time.Second)))
		defer ticker.Stop()
		for range ticker.C {
			<-lb.queue
		}
	}()

	return lb
}

// Allow 尝试放入漏桶，返回是否成功
func (lb *LeakyBucket) Allow() bool {
	select {
	case lb.queue <- struct{}{}:
		return true
	default:
		// 桶满了，拒绝
		return false
	}
}
