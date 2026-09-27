# ADR 0001: 秒杀与订单服务职责解耦、库存一致性修复与多级结果下发架构

## 状态
已接受 (Accepted) - 2026-09-27

## 背景与痛点
1. **微服务职责错位**：原本规划的秒杀服务 (`cmd/seckill`) 既生产订单消息又启动了消费线程直接写入 PostgreSQL，而订单服务 (`cmd/order`) 未消费任何 MQ 消息，失去了削峰解耦与独立扩容的意义。
2. **库存硬编码与二次超卖致命缺陷**：
   - Redis Lua 扣减脚本硬编码 `-1`，忽略客户端传入的 `quantity`；已购集合采用 Set (`SADD`)，无法支持单人多张限购 (`MaxPerUser > 1`)。
   - 数据库库存更新方法 `UpdateStock` 原实现为 `UPDATE ticket_types SET stock = stock - ?`。在消费者落库失败触发回滚时，调用该方法导致库存再次被扣减（双重扣减）。
3. **分布式 WebSocket 结果孤岛**：
   - 消费者落库后仅通过进程内局部 Hub 推送，而在分布式或单独 `ws-gateway` 模式下长连接位于网关 Pod，导致用户无法收到结果。
   - 仅依赖 Redis PubSub 属于 Fire-and-Forget，存在瞬断丢消息隐患。

## Council 决策结果

### 核心决议
1. **服务职责彻底归位**：
   - `seckill` 服务纯粹化：仅执行 IP/用户限流、Redis Lua 原子扣减（多配额校验）、投递 Kafka 消息并立即响应用户排队态。
   - `order` 服务主导落库：启动 Kafka / Redis Stream 消费者，执行幂等检查、数据库行级扣减、真实订单事务落库。
2. **原子库存与限购重构**：
   - Redis Lua 扣减脚本升级：支持传入动态数量 `quantity` 和 `max_per_user`；购买记录改用 Hash (`seckill:{activityID}:bought`) 存储 `user_id -> count`，原子判断 `current + quantity <= max_per_user`。
   - 回滚 Lua 脚本升级：对称扣减用户购买计数并返还商品库存。
   - 数据库 DAO 拆分：明确拆分 `AtomicDeductStock(id, qty)` 与 `AddStock(id, qty)`，杜绝符号混淆导致的负负得正或二次扣减。
3. **双通道结果通知与兜底机制（WebSocket + Redis 缓存短轮询）**：
   - 跨节点通知：在 `order` 消费者中注入 `WsRouter`，落库成功/失败时发布至 Redis PubSub 用户通道 `ws:user:{userID}`。
   - 结果缓存与降级轮询：消费者将订单最终状态写入 Redis `ticket:result:{order_no}`（TTL 30分钟），暴露 `/api/tickets/result/:order_no` 查询接口，彻底消除长连接丢消息导致的客户端死等风险。

## 影响评估
- **一致性**：彻底消除秒杀并发下负库存与回滚反向扣减 Bug，单人多张限购由 Redis Lua 严格原子保障。
- **高可用**：秒杀请求下沉至 Redis + Kafka 毫秒级响应，订单服务按数据库承受能力平滑消费，系统具备真正的水平扩展能力。
- **容灾能力**：双通道通知机制避免了单点 WebSocket 丢包导致的用户刷屏雪崩。
