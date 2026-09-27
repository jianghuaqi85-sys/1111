# ADR 0003: 读热点 SingleFlight 缓存聚合与死信队列（DLQ）幂等补偿引擎

## 状态
已接受 (Accepted) - 经 Council (Architect, Skeptic, Pragmatist, Critic) 一致裁决

## 背景与问题陈述
在分布式高并发票务系统中，存在两个阻碍系统走向生产级高可用与资损安全的架构缺陷：
1. **读热点击穿与性能瓶颈**：
   `EventService.GetEvent`、`GetEventStock`、`ListEvents` 无缓存防护，直接穿透查询 PostgreSQL。在爆款演出（如巨星演唱会）开票前夕，数万至数十万用户同时刷新详情页，极易引发缓存穿透与连接池瞬间耗尽。
2. **死信队列（DLQ）黑洞与资源泄漏**：
   在异步出票链路中，消息重试超过最大限制（3次）后被推入 Kafka `ticket.orders.dlq`，随后无任何监听补偿者。这导致前置由 Redis 预扣的库存与用户的限购配额被永久扣减却未生成订单，形成严重的业务资损与用户客诉。
3. **“幽灵订单”导致的二次超卖陷阱**（Council 洞察）：
   若 DLQ 补偿机制在未检查数据库实际落库状态的情况下盲目回滚 Redis 库存，一旦慢事务或网络分区导致订单在稍后已落库成功，重复释放库存将导致致命的超卖事故。

## Council 决策辩论
- **Architect (架构师)**: 提议构建 L1 本地缓存 + L2 Redis + SingleFlight + DLQ 自动化消费补偿与落库审计。
- **Skeptic (怀疑论者)**: 坚决否定 Redis Pub/Sub 广播双级缓存的过度设计，指出 SingleFlight 聚合后打到 Redis 的流量完全在 Redis 承载范围内；警告 DLQ 补偿绝不能靠人工，必须自动止血。
- **Pragmatist (务实主义者)**: 认同 Redis + SingleFlight + 短 TTL (搭配微小 Jitter 防雪崩)；强调 DLQ 补偿流程必须轻量直接，状态机必须防止乱序击穿。
- **Critic (批判家)**: 揭露 Pub/Sub 扇出风暴在秒杀瞬时打爆 Redis 主线程的巨大风险；指出“幽灵订单”（超时误判但 DB 最终写入成功）会因盲目回滚导致隐蔽超卖。

## 架构决议 (Decisions)

### 1. 读热点防护：Redis + SingleFlight + Jitter TTL + 空值防穿透
1. **SingleFlight 并发聚合**：
   在 `EventService` 中引入 `golang.org/x/sync/singleflight`，对相同的 `event_id` 或列表查询，多并发仅允许 1 个请求穿透到底层存储，其余请求挂起并复用其结果。
2. **两级缓存体系（无跨节点 Pub/Sub 广播）**：
   - 优先查 Redis 序列化缓存（TTL 30s + 0~5s 随机 Jitter，防止缓存雪崩）。
   - 若查询结果为空（活动不存在），写入空占位符（TTL 5s），彻底防范恶意 ID 穿透数据库。
   - 写操作（`UpdateEvent`, `PublishEvent`, `UnpublishEvent`）执行后，主动执行 Redis `Del` 淘汰缓存，保证写后强一致。
3. **库存快照极短缓存 (1s) 保护**：
   对于实时性要求极高的 `GetEventStock`，基于 Ristretto 本地缓存（TTL 1s）配合 SingleFlight，兼顾实时性与万级吞吐。

### 2. 死信队列（DLQ）幂等补偿引擎
1. **构建独立消费者 `DLQConsumer`**：
   监听 `ticket.orders.dlq` 主题（或 Redis Stream 备用 DLQ）。
2. **防“幽灵订单”两阶段状态检测**：
   - 第一步：检查数据库中是否存在该消息对应的订单号或幂等记录。
   - 若订单已存在并处于有效状态（如 `reserved` / `paid`），说明主消费端仅是网络超时或 ACK 丢失，判定为误报，将 DLQ 记录标记为 `already_succeeded`，**严禁回滚库存**。
   - 若订单确未生成，安全调用 `SeckillRollbackWithQuantity` 释放 Redis 预扣库存，恢复用户购票配额，并通过 WebSocket 通知用户“出票失败，库存与配额已退回”。
3. **死信审计表 `dlq_records` 与管理后台介入**：
   - 将每条死信消息、异常堆栈、消费重试次数、补偿结果持久化至数据库。
   - 提供管理后台（Admin）REST API：`GET /admin/dlq`（分页查询死信记录）与 `POST /admin/dlq/:id/replay`（手动强制重试/复核）。

## 预期效果与收益
1. **读端吞吐量提升 100 倍**：在热点活动访问激增时，数据库查询次数被 SingleFlight + Redis 削减 99% 以上，数据库 CPU 保持平稳。
2. **消除库存资损风险**：DLQ 自动补偿彻底消除消息失败造成的库存与限额泄漏，幽灵订单防超卖机制从根源守住数据一致性底线。
3. **运维与可观测闭环**：死信全流程可查、可控、可重放。
