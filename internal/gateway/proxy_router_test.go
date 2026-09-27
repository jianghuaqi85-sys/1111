package gateway

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"order-system/internal/config"
)

func TestProxyRouter_RoutingAndAuth(t *testing.T) {
	jwtSecret := "test-secret-key-12345"

	// 1. 启动一个 Mock Upstream 服务 (模拟 order 服务)
	var receivedUserID, receivedUserRole string
	mockOrderServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedUserID = r.Header.Get("X-User-ID")
		receivedUserRole = r.Header.Get("X-User-Role")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"order_ok"}`))
	}))
	defer mockOrderServer.Close()

	// 2. 配置 Gateway
	cfg := &config.Config{
		JWT: config.JWTConfig{
			Secret: jwtSecret,
			Expire: 3600,
		},
		Services: config.ServicesConfig{
			OrderURL: mockOrderServer.URL,
		},
	}

	router := NewProxyRouter(cfg, nil)

	// 3. 测试无需认证的健康检查
	healthReq := httptest.NewRequest("GET", "/health", nil)
	healthRec := httptest.NewRecorder()
	router.ServeHTTP(healthRec, healthReq)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("expected /health status 200, got %d", healthRec.Code)
	}

	// 4. 测试未带 Token 访问受保护接口
	unauthReq := httptest.NewRequest("GET", "/api/tickets", nil)
	unauthRec := httptest.NewRecorder()
	router.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected unauthorized status 401, got %d", unauthRec.Code)
	}

	// 5. 生成合法 JWT Token
	claims := jwt.MapClaims{
		"user_id": float64(42),
		"role":    "customer",
		"exp":     time.Now().Add(time.Hour).Unix(),
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	tokenStr, err := token.SignedString([]byte(jwtSecret))
	if err != nil {
		t.Fatalf("failed to sign test token: %v", err)
	}

	// 6. 带 Token 访问 /api/tickets，验证反代转发与 Header 注入
	authReq := httptest.NewRequest("GET", "/api/tickets", nil)
	authReq.Header.Set("Authorization", "Bearer "+tokenStr)
	authRec := httptest.NewRecorder()
	router.ServeHTTP(authRec, authReq)

	if authRec.Code != http.StatusOK {
		t.Fatalf("expected status 200 from upstream, got %d, body=%s", authRec.Code, authRec.Body.String())
	}
	if receivedUserID != "42" {
		t.Fatalf("expected upstream to receive X-User-ID '42', got '%s'", receivedUserID)
	}
	if receivedUserRole != "customer" {
		t.Fatalf("expected upstream to receive X-User-Role 'customer', got '%s'", receivedUserRole)
	}

	// 7. 测试伪造/无效的 JWT Token
	invalidReq := httptest.NewRequest("GET", "/api/tickets", nil)
	invalidReq.Header.Set("Authorization", "Bearer invalid-garbage-token")
	invalidRec := httptest.NewRecorder()
	router.ServeHTTP(invalidRec, invalidReq)
	if invalidRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected unauthorized status 401 for invalid token, got %d", invalidRec.Code)
	}

	// 8. 测试未配置的微服务 (如 Admin 未配置)
	adminReq := httptest.NewRequest("GET", "/admin/stats", nil)
	adminReq.Header.Set("Authorization", "Bearer "+tokenStr)
	adminRec := httptest.NewRecorder()
	router.ServeHTTP(adminRec, adminReq)
	if adminRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for unconfigured admin upstream, got %d", adminRec.Code)
	}
}

func TestProxyRouter_SeckillAndAdminRouting(t *testing.T) {
	jwtSecret := "test-secret-key-12345"

	var seckillHit, adminHit bool
	mockSeckillServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seckillHit = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"seckill_ok"}`))
	}))
	defer mockSeckillServer.Close()

	mockAdminServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		adminHit = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"admin_ok"}`))
	}))
	defer mockAdminServer.Close()

	cfg := &config.Config{
		JWT: config.JWTConfig{Secret: jwtSecret, Expire: 3600},
		Services: config.ServicesConfig{
			SeckillURL: mockSeckillServer.URL,
			AdminURL:   mockAdminServer.URL,
		},
	}
	router := NewProxyRouter(cfg, nil)

	claims := jwt.MapClaims{"user_id": float64(10), "role": "admin", "exp": time.Now().Add(time.Hour).Unix()}
	tokenStr, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(jwtSecret))

	// Test Seckill route
	req1 := httptest.NewRequest("POST", "/api/tickets/purchase", nil)
	req1.Header.Set("Authorization", "Bearer "+tokenStr)
	rec1 := httptest.NewRecorder()
	router.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK || !seckillHit {
		t.Fatalf("expected seckill hit with 200, got status %d", rec1.Code)
	}

	// Test Admin route
	req2 := httptest.NewRequest("GET", "/admin/users", nil)
	req2.Header.Set("Authorization", "Bearer "+tokenStr)
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !adminHit {
		t.Fatalf("expected admin hit with 200, got status %d", rec2.Code)
	}
}
