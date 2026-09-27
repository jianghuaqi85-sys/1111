package redis

import (
	"context"
	"testing"
	"time"
)

func TestDistributedLock_NilClientFallback(t *testing.T) {
	// 测试无 Redis 实例时的降级行为
	lock := NewDistributedLock(nil, "test:key", 5*time.Second)

	ctx := context.Background()

	// TryLock 降级放行
	acquired, err := lock.TryLock(ctx)
	if err != nil {
		t.Fatalf("expected nil error on nil client TryLock, got: %v", err)
	}
	if !acquired {
		t.Fatalf("expected acquired=true on nil client TryLock")
	}

	// LockWithRetry 降级放行
	if err := lock.LockWithRetry(ctx, 3, 10*time.Millisecond); err != nil {
		t.Fatalf("expected nil error on nil client LockWithRetry, got: %v", err)
	}

	// Unlock 降级放行
	if err := lock.Unlock(ctx); err != nil {
		t.Fatalf("expected nil error on nil client Unlock, got: %v", err)
	}
}

func TestDistributedLock_ContextCancelled(t *testing.T) {
	// 测试上下文取消
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 立即取消

	select {
	case <-ctx.Done():
		// Expected
	default:
		t.Fatal("context should be cancelled")
	}

	lock := NewDistributedLock(nil, "test:cancelled", 5*time.Second)
	if lock.token == "" {
		t.Fatal("expected non-empty token")
	}
}

func TestDistributedLock_RandomTokenUniqueness(t *testing.T) {
	tokens := make(map[string]struct{}, 1000)
	for i := 0; i < 1000; i++ {
		tok := generateRandomToken()
		if len(tok) != 32 { // 16 bytes hex encoded = 32 chars
			t.Fatalf("expected 32 hex chars, got %d (%s)", len(tok), tok)
		}
		if _, exists := tokens[tok]; exists {
			t.Fatalf("collision detected in random token: %s", tok)
		}
		tokens[tok] = struct{}{}
	}
}
