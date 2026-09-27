package gateway

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"

	"order-system/internal/config"
	"order-system/internal/middleware"
	"order-system/internal/pkg/constants"
	"order-system/internal/pkg/logger"
)

// ProxyRouter 微服务 API 网关反向代理路由器
type ProxyRouter struct {
	cfg          *config.Config
	redisClient  *redis.Client
	transport    *http.Transport
	seckillProxy *httputil.ReverseProxy
	orderProxy   *httputil.ReverseProxy
	adminProxy   *httputil.ReverseProxy
	wsProxy      *httputil.ReverseProxy
}

// NewProxyRouter 创建高性能反向代理网关路由器
func NewProxyRouter(cfg *config.Config, redisClient *redis.Client) *gin.Engine {
	r := gin.New()

	r.Use(middleware.RecoveryMiddleware())
	r.Use(middleware.OpenTelemetry())
	r.Use(middleware.ErrorHandler())
	r.Use(gin.Logger())

	corsConfig := cors.Config{
		AllowMethods:     []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowHeaders:     []string{"Origin", "Content-Type", "Authorization", "X-User-ID", "X-User-Role"},
		ExposeHeaders:    []string{"Content-Length"},
		AllowCredentials: true,
		MaxAge:           12 * time.Hour,
	}
	if len(cfg.AllowOrigins) > 0 {
		corsConfig.AllowOrigins = cfg.AllowOrigins
	} else {
		corsConfig.AllowAllOrigins = true
		corsConfig.AllowCredentials = false // when AllowAllOrigins is true, AllowCredentials must be false in standard CORS
	}
	r.Use(cors.New(corsConfig))

	// 全局连接池深度调优（支撑万级并发代理转发，规避 Socket 耗尽与 GC 停顿）
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        1000,
		MaxIdleConnsPerHost: 200,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
	}

	p := &ProxyRouter{
		cfg:         cfg,
		redisClient: redisClient,
		transport:   transport,
	}

	p.initProxies()

	// 基础健康检查与服务发现状态
	r.GET("/health", p.healthHandler)

	// 全局限流公用组
	public := r.Group("")
	public.Use(middleware.RateLimitMiddleware(redisClient, constants.PublicRateLimit, constants.RateLimitWindow))
	{
		public.POST("/register", p.forwardTo(p.orderProxy))
		public.POST("/login", p.forwardTo(p.orderProxy))
	}

	// 认证前缀组
	apiAuth := r.Group("/api/auth")
	{
		apiAuth.Any("/*path", p.forwardTo(p.orderProxy))
	}

	// 秒杀核心组（高频瞬时流量）
	seckillGroup := r.Group("/api")
	seckillGroup.Use(p.jwtEdgeAuth())
	{
		seckillGroup.POST("/tickets/purchase", p.forwardTo(p.seckillProxy))
		seckillGroup.GET("/events", p.forwardTo(p.seckillProxy))
		seckillGroup.GET("/events/:id", p.forwardTo(p.seckillProxy))
		seckillGroup.GET("/events/:id/stock", p.forwardTo(p.seckillProxy))
		seckillGroup.GET("/events/:id/shows", p.forwardTo(p.seckillProxy))
		seckillGroup.POST("/queue/:event_id/join", p.forwardTo(p.seckillProxy))
		seckillGroup.GET("/queue/:event_id/position", p.forwardTo(p.seckillProxy))
		seckillGroup.POST("/queue/:event_id/leave", p.forwardTo(p.seckillProxy))
		seckillGroup.POST("/waitlist/:event_id/join", p.forwardTo(p.seckillProxy))
		seckillGroup.GET("/waitlist/:event_id/position", p.forwardTo(p.seckillProxy))
		seckillGroup.POST("/waitlist/:event_id/leave", p.forwardTo(p.seckillProxy))
	}

	// 订单与业务核心组
	orderGroup := r.Group("/api")
	orderGroup.Use(p.jwtEdgeAuth())
	{
		orderGroup.GET("/profile", p.forwardTo(p.orderProxy))
		orderGroup.GET("/tickets", p.forwardTo(p.orderProxy))
		orderGroup.GET("/tickets/result/:order_no", p.forwardTo(p.orderProxy))
		orderGroup.GET("/tickets/order/:order_no", p.forwardTo(p.orderProxy))
		orderGroup.GET("/tickets/:id", p.forwardTo(p.orderProxy))
		orderGroup.POST("/tickets/:id/pay", p.forwardTo(p.orderProxy))
		orderGroup.POST("/tickets/:id/cancel", p.forwardTo(p.orderProxy))
		orderGroup.POST("/tickets/:id/use", p.forwardTo(p.orderProxy))

		orderGroup.Any("/transfer/*path", p.forwardTo(p.orderProxy))
		orderGroup.POST("/transfer", p.forwardTo(p.orderProxy))
		orderGroup.Any("/marketplace/*path", p.forwardTo(p.orderProxy))
		orderGroup.GET("/marketplace", p.forwardTo(p.orderProxy))
		orderGroup.POST("/marketplace", p.forwardTo(p.orderProxy))
		orderGroup.Any("/promo/*path", p.forwardTo(p.orderProxy))
	}

	// 后台管理组
	adminGroup := r.Group("/admin")
	adminGroup.Use(p.jwtEdgeAuth())
	{
		adminGroup.Any("/*path", p.forwardTo(p.adminProxy))
		adminGroup.GET("", p.forwardTo(p.adminProxy))
	}

	// WebSocket 长连接推送网关反代
	if p.wsProxy != nil {
		r.GET("/ws", p.forwardTo(p.wsProxy))
	}

	logger.Info("[Gateway] API Gateway Reverse Proxy initialized",
		"seckill_url", cfg.Services.SeckillURL,
		"order_url", cfg.Services.OrderURL,
		"admin_url", cfg.Services.AdminURL,
		"ws_gateway_url", cfg.Services.WsGatewayURL,
	)

	return r
}

func (p *ProxyRouter) initProxies() {
	if p.cfg.Services.SeckillURL != "" {
		p.seckillProxy = p.createSingleHostReverseProxy(p.cfg.Services.SeckillURL)
	}
	if p.cfg.Services.OrderURL != "" {
		p.orderProxy = p.createSingleHostReverseProxy(p.cfg.Services.OrderURL)
	}
	if p.cfg.Services.AdminURL != "" {
		p.adminProxy = p.createSingleHostReverseProxy(p.cfg.Services.AdminURL)
	}
	if p.cfg.Services.WsGatewayURL != "" {
		p.wsProxy = p.createSingleHostReverseProxy(p.cfg.Services.WsGatewayURL)
	}
}

func (p *ProxyRouter) createSingleHostReverseProxy(targetURL string) *httputil.ReverseProxy {
	target, err := url.Parse(targetURL)
	if err != nil {
		logger.Error("[Gateway] Invalid upstream URL", "url", targetURL, "error", err)
		return nil
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = p.transport

	originalDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		originalDirector(req)
		req.Host = target.Host
	}

	proxy.ErrorHandler = func(w http.ResponseWriter, req *http.Request, err error) {
		logger.Error("[Gateway] Upstream request failed", "target", targetURL, "path", req.URL.Path, "error", err)
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"bad gateway: upstream service unavailable"}`))
	}

	return proxy
}

type proxyResponseWriter struct {
	w gin.ResponseWriter
}

func (p *proxyResponseWriter) Header() http.Header {
	return p.w.Header()
}

func (p *proxyResponseWriter) Write(b []byte) (int, error) {
	return p.w.Write(b)
}

func (p *proxyResponseWriter) WriteHeader(statusCode int) {
	p.w.WriteHeader(statusCode)
}

func (p *proxyResponseWriter) Flush() {
	p.w.Flush()
}

func (p *proxyResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return p.w.Hijack()
}

func (p *ProxyRouter) forwardTo(proxy *httputil.ReverseProxy) gin.HandlerFunc {
	return func(c *gin.Context) {
		if proxy == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "upstream service not configured"})
			return
		}
		// 使用 proxyResponseWriter 屏蔽已弃用的 CloseNotify 接口并支持 Hijack 与 Flush
		proxy.ServeHTTP(&proxyResponseWriter{w: c.Writer}, c.Request)
	}
}

// jwtEdgeAuth 边缘鉴权中间件：验签并把身份注入到下游 Headers (X-User-ID, X-User-Role)
func (p *ProxyRouter) jwtEdgeAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		var tokenString string
		if len(authHeader) > 7 && authHeader[:7] == "Bearer " {
			tokenString = authHeader[7:]
		} else {
			tokenString = c.Query("token")
		}

		if tokenString == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "authorization header or token required"})
			return
		}

		// 黑名单校验
		if p.redisClient != nil {
			isBlacklisted, err := p.redisClient.Exists(c.Request.Context(), "blacklist:"+tokenString).Result()
			if err == nil && isBlacklisted > 0 {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "token revoked"})
				return
			}
		}

		token, err := jwt.Parse(tokenString, func(t *jwt.Token) (interface{}, error) {
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
			}
			return []byte(p.cfg.JWT.Secret), nil
		})

		if err != nil || !token.Valid {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid token"})
			return
		}

		claims, ok := token.Claims.(jwt.MapClaims)
		if !ok {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid token claims"})
			return
		}

		var userID uint
		switch v := claims["user_id"].(type) {
		case float64:
			userID = uint(v)
		case int:
			userID = uint(v)
		case int64:
			userID = uint(v)
		case uint:
			userID = v
		default:
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "user_id not found in token"})
			return
		}

		role, _ := claims["role"].(string)

		// 注入到转发给下游微服务的请求头中，避免下游微服务二次查库验签
		c.Request.Header.Set("X-User-ID", fmt.Sprintf("%d", userID))
		c.Request.Header.Set("X-User-Role", role)

		c.Next()
	}
}

func (p *ProxyRouter) healthHandler(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":  "ok",
		"mode":    "proxy_gateway",
		"time":    time.Now().Format(time.RFC3339),
		"services": gin.H{
			"seckill":    p.cfg.Services.SeckillURL,
			"order":      p.cfg.Services.OrderURL,
			"admin":      p.cfg.Services.AdminURL,
			"ws_gateway": p.cfg.Services.WsGatewayURL,
		},
	})
}
