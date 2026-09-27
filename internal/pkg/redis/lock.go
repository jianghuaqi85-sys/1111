package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrLockFailed       = errors.New("failed to acquire distributed lock")
	ErrLockNotHeld      = errors.New("lock is not held by current instance")
	ErrLockContextDone  = errors.New("lock context cancelled or timed out")
)

const unlockLuaScript = `
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
`

// DistributedLock 轻量级 Redis 分布式排他锁（单实例/主从集群安全版）
type DistributedLock struct {
	client redis.Cmdable
	key    string
	token  string
	ttl    time.Duration
}

// NewDistributedLock 创建分布式锁实例
func NewDistributedLock(client redis.Cmdable, key string, ttl time.Duration) *DistributedLock {
	if ttl <= 0 {
		ttl = 5 * time.Second
	}
	return &DistributedLock{
		client: client,
		key:    key,
		token:  generateRandomToken(),
		ttl:    ttl,
	}
}

// TryLock 尝试单次抢占锁（非阻塞）
func (l *DistributedLock) TryLock(ctx context.Context) (bool, error) {
	if l.client == nil {
		return true, nil // 无 Redis 降级放行，由 DB 兜底
	}

	success, err := l.client.SetNX(ctx, l.key, l.token, l.ttl).Result()
	if err != nil {
		return false, fmt.Errorf("redis error while acquiring lock: %w", err)
	}
	return success, nil
}

// LockWithRetry 尝试抢占锁（带退避重试与上下文超时控制）
func (l *DistributedLock) LockWithRetry(ctx context.Context, maxRetries int, retryInterval time.Duration) error {
	if l.client == nil {
		return nil
	}

	for i := 0; i <= maxRetries; i++ {
		select {
		case <-ctx.Done():
			return ErrLockContextDone
		default:
		}

		acquired, err := l.TryLock(ctx)
		if err != nil {
			return err
		}
		if acquired {
			return nil
		}

		if i < maxRetries {
			select {
			case <-ctx.Done():
				return ErrLockContextDone
			case <-time.After(retryInterval):
			}
		}
	}

	return ErrLockFailed
}

// Unlock 安全释放锁（通过 Lua 脚本原子校验 Token，防止误删并发锁）
func (l *DistributedLock) Unlock(ctx context.Context) error {
	if l.client == nil {
		return nil
	}

	res, err := l.client.Eval(ctx, unlockLuaScript, []string{l.key}, l.token).Result()
	if err != nil {
		return fmt.Errorf("failed to execute unlock lua script: %w", err)
	}

	if count, ok := res.(int64); ok && count == 0 {
		return ErrLockNotHeld
	}
	return nil
}

// generateRandomToken 生成 16 字节高熵随机 Token
func generateRandomToken() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
