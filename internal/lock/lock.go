package lock

import (
	"context"
	"fmt"
	"time"

	"github.com/go-redis/redis/v8"
)

// RedisLock Redis 分布式锁
type RedisLock struct {
	client    *redis.Client
	keyPrefix string
}

// NewRedisLock 创建分布式锁
func NewRedisLock(client *redis.Client) *RedisLock {
	return &RedisLock{
		client:    client,
		keyPrefix: "seckill:lock:",
	}
}

// TryLock 尝试获取锁
// key: 锁名称（如 product_id）
// value: 锁持有者标识（通常用唯一 ID，防止误解锁）
// ttl: 锁过期时间，防止死锁
// 返回 true 表示获取成功
func (rl *RedisLock) TryLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, error) {
	lockKey := rl.keyPrefix + key
	// SET key value NX EX ttl —— 只有 key 不存在时才设置成功
	ok, err := rl.client.SetNX(ctx, lockKey, value, ttl).Result()
	if err != nil {
		return false, fmt.Errorf("redis setnx error: %w", err)
	}
	return ok, nil
}

// Unlock 释放锁
// 使用 Lua 脚本保证原子性：只有持有者才能释放
func (rl *RedisLock) Unlock(ctx context.Context, key string, value string) error {
	lockKey := rl.keyPrefix + key

	// Lua 脚本：先判断 value 是否匹配，匹配才删除
	script := `
		if redis.call("GET", KEYS[1]) == ARGV[1] then
			return redis.call("DEL", KEYS[1])
		else
			return 0
		end
	`
	result, err := rl.client.Eval(ctx, script, []string{lockKey}, value).Result()
	if err != nil {
		return fmt.Errorf("redis unlock error: %w", err)
	}
	if result.(int64) == 0 {
		return fmt.Errorf("unlock failed: lock not owned by %s", value)
	}
	return nil
}
