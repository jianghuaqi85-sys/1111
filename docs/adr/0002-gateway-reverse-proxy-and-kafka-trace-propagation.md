# ADR 0002: API 网关反向代理路由、全微服务拓扑编排与 Kafka 端到端分布式链路追踪

## 状态
已接受 (Accepted) - 2026-09-27

## 背景与痛点
1. **网关与架构图脱节**：系统架构图将 `cmd/api` 标注为 API Gateway & BFF，但代码实现中未提供反向代理路由转发能力，导致其无法驱动独立部署的 `seckill`、`order`、`admin` 和 `ws-gateway` 微服务。
2. **分布式链路追踪全线断裂**：OpenTelemetry 仅在 Gin 内部创建局部 Span，未配置全局 W3C Propagator；Kafka 生产者未注入 TraceContext，消费者亦未提取，导致 HTTP 请求与消息队列消费在 Jaeger 拓扑图中割裂为孤立碎片。
3. **本地微服务联调与容器化缺失**：`docker-compose.yml` 仅提供单体容器编排，无法一键启动微服务多容器集群进行集成测试。

## Council 决策结果

### 核心决议
1. **高性能反向代理网关（BFF Gateway）**：
   - 在 `internal/gateway` 中提供高吞吐的 `ReverseProxyRouter`，基于 Go 标准库 `httputil.ReverseProxy` 实现。
   - 深度调优网关传输层连接池：`MaxIdleConns: 1000`, `MaxIdleConnsPerHost: 200`, `IdleConnTimeout: 90s`，规避高并发秒杀反代下的 Socket 耗尽与 GC 停顿。
   - 边缘认证与 Header 透传：网关统一进行 IP 限流与 JWT 验签，通过 `X-User-ID`, `X-User-Role` 透传给下游微服务，减轻各微服务内部重复数据库鉴权压力。
   - 静态配置驱动：当配置了 `SERVICES_SECKILL_URL`、`SERVICES_ORDER_URL` 等环境变量时开启代理网关，否则平滑保留本地单体路由模式。
2. **端到端 W3C 链路追踪闭环**：
   - 全局注册 `propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})`。
   - Gin 中间件从 HTTP Header 提取上游 `traceparent`；
   - Kafka Producer 实现 `KafkaHeaderCarrier` 将 TraceContext 注入 `kgo.Record` Header；
   - Kafka Consumer 针对单条 Record 独立提取 Context 派生 Span，彻底规避批处理消费下的上下文串线与链路污染陷阱。
3. **双形态容器化编排**：
   - 升级 `Dockerfile`，多阶段编译输出所有微服务程序二进制文件。
   - 提供 `docker-compose.yml`（单体快速试用）与 `docker-compose.microservices.yml`（全套微服务完整拓扑）。

## 影响评估
- **工程可维护性**：架构设计与落地代码 100% 对齐，既能单机快速调试，又能容器化无缝集群联调。
- **可观测性**：在 Jaeger 中形成完整从用户请求 -> API 网关 -> 秒杀服务 -> Kafka -> 订单服务落库 -> WebSocket 推送的单条完整 Trace 树。
- **高并发稳定性**：网关层连接池得到定制化复用保护，避免了端口与连接风暴。
