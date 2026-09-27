# ADR 0005: GORM v2 真实行锁修复、CAS 状态机硬防护与轻量级 Redis 分布式锁体系

## 状态
已接受 (Accepted) - 经 Council (Architect, Skeptic, Pragmatist, Critic) 一致裁决

## 背景与问题陈述
在票据流转（转赠、二次挂牌发售、二手市场购买）链路中，发现一个隐蔽的资损级缺陷：
1. **GORM v2 行锁完全失效**：
   在 `MarketplaceService.BuyListing` 中，历史代码使用了 GORM v1 遗留的语法 `tx.Set("gorm:query_option", "FOR UPDATE")`。在 GORM v2 下，此设置被静默忽略，实际生成的 SQL 为不带排他锁的普通 `SELECT ... LIMIT 1`。在高并发多人抢购同一张二手票时，无任何行级锁保护，极易导致并发双花与所有权冲突。
2. **缺乏状态机 CAS 原子兜底**：
   更新票务所有权与商品状态时未绑定前置状态断言（如 `WHERE id = ? AND status = 'active'`），无法防止慢事务覆盖。
3. **缺乏应用层并发互斥挡板**：
   并发请求直接穿透至数据库事务，加剧连接池排队与锁争用风险。

## Council 决策辩论
- **Architect (架构师)**: 提议修复 GORM v2 `clause.Locking`，并引入带 Watchdog 自动续期的 Redis 分布式锁。
- **Skeptic (怀疑论者)**: 坚决否决 Watchdog 与 Redlock 的过度设计，强调分布式锁无法替代数据库 ACID，真正的信任根在于数据库的真实行锁与 CAS 条件更新。
- **Pragmatist (务实主义者)**: 认同用最低成本修复行锁漏洞；提议 5~10 秒短固定 TTL + Lua 原子释放作为轻量 Redis 挡板，严禁过度设计。
- **Critic (批判家)**: 指出事务超时（`context.WithTimeout`）对于防止慢查询打死连接池的关键作用，支持单 Redis 锁 + DB 双重防护。

## 架构决议 (Decisions)

### 1. GORM v2 真实排他锁与 CAS 状态机重构
1. **修复 GORM v2 行级锁**：
   将 `tx.Set("gorm:query_option", "FOR UPDATE")` 彻底重构为 GORM v2 官方标准的：
   ```go
   tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", listingID).First(&listing)
   ```
2. **CAS 状态机原子更新 (Defense-in-Depth)**：
   在更新状态与转移所有权时，增加严格的条件约束：
   ```go
   res := tx.Model(&db.MarketplaceListing{}).
       Where("id = ? AND status = 'active'", listingID).
       Updates(...)
   if res.RowsAffected == 0 {
       return fmt.Errorf("商品已被他人购买或下架")
   }
   ```
   从物理存储层彻底封死任何双花与重入可能。

### 2. 轻量级 Redis 分布式锁 (Lightweight Mutex)
1. **轻量无状态设计**：
   在 `internal/pkg/redis` 中实现 `DistributedLock`：
   - 基于 `SET key token NX PX ttl`（默认 TTL 5~10 秒）。
   - 采用标准库 `crypto/rand` 生成唯一的客户端 Token，防止误删他人的锁。
   - 采用 Lua 脚本执行原子核验与删除：
     ```lua
     if redis.call("get", KEYS[1]) == ARGV[1] then
         return redis.call("del", KEYS[1])
     else
         return 0
     end
     ```
   - 坚决不引入 Watchdog 异步协程，避免 Goroutine 泄漏与网络分区死锁风险。
2. **业务集成作为第一道削峰挡板**：
   在 `BuyListing`、`RequestTransfer`、`CreateListing` 执行前，尝试获取 `lock:listing:{id}` 或 `lock:ticket:{id}`。未抢到锁的并发请求在进入 DB 事务前直接快速失败，保护数据库连接池。

## 预期效果与收益
1. **彻底消除二手票双花与资损漏洞**：真实行锁 + CAS 状态机提供绝对数据库级物理保障。
2. **显著减轻数据库排队压力**：应用层分布式锁提前拦截 90% 以上针对同一稀缺票源的并发击穿。
3. **架构极简可靠**：零 Goroutine 泄漏风险，零复杂运维依赖。
