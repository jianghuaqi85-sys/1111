package mq

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gorm.io/gorm"

	"order-system/internal/pkg/db"
	appkafka "order-system/internal/pkg/kafka"
	"order-system/internal/pkg/logger"
	"order-system/internal/pkg/redis/pkgredis"
	"order-system/internal/pkg/ws"
	"order-system/internal/repository"
)

// DLQConsumer 死信队列消费者与自动补偿引擎
type DLQConsumer struct {
	consumer       *appkafka.Consumer
	dlqRepo        repository.DLQRepository
	ticketRepo     repository.TicketRepository
	ticketTypeRepo repository.TicketTypeRepository
	redis          *pkgredis.RedisClientWrapper
	wsHub          *ws.Hub
}

// NewDLQConsumer 创建 DLQ 消费者与补偿引擎
func NewDLQConsumer(
	brokers []string,
	database *gorm.DB,
	wsHub *ws.Hub,
	redis *pkgredis.RedisClientWrapper,
) (*DLQConsumer, error) {
	c := &DLQConsumer{
		dlqRepo:        repository.NewDLQRepository(database),
		ticketRepo:     repository.NewTicketRepository(database),
		ticketTypeRepo: repository.NewTicketTypeRepository(database),
		redis:          redis,
		wsHub:          wsHub,
	}

	consumer, err := appkafka.NewConsumer(appkafka.ConsumerConfig{
		Brokers:    brokers,
		Topic:      TicketOrderDLQTopic,
		Group:      "ticket-order-dlq-compensator",
		Handler:    c.handleDLQMessage,
		MaxRetries: 1, // DLQ 本身不再循环重试
		DLQTopic:   "",
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create DLQ consumer: %w", err)
	}

	c.consumer = consumer
	return c, nil
}

// Start 启动 DLQ 消费循环
func (c *DLQConsumer) Start(ctx context.Context) {
	logger.Info("[DLQ] Starting DLQ compensation consumer...")
	c.consumer.Start(ctx)
}

// handleDLQMessage 处理单条死信消息并执行幂等安全补偿
func (c *DLQConsumer) handleDLQMessage(ctx context.Context, key, value []byte) error {
	var ticketMsg TicketMessage
	if err := json.Unmarshal(value, &ticketMsg); err != nil {
		logger.Error("[DLQ] Failed to unmarshal dead letter message", "error", err)
		return nil
	}

	logger.Warn("[DLQ] Received dead-letter message",
		"user_id", ticketMsg.UserID,
		"event_id", ticketMsg.EventID,
		"ticket_type_id", ticketMsg.TicketTypeID,
		"quantity", ticketMsg.Quantity,
	)

	// 1. 获取幂等 Key 并查询是否存在关联订单号
	idempotentKey := fmt.Sprintf("mq:processed:%d:%d:%d:%d",
		ticketMsg.UserID, ticketMsg.EventID, ticketMsg.TicketTypeID, ticketMsg.Timestamp)

	var orderNo string
	if c.redis != nil {
		orderNo, _ = c.redis.Client().Get(ctx, idempotentKey).Result()
	}

	// 2. 防“幽灵订单”检查：严防消费超时误判但 DB 实际已落库成功的隐蔽超卖
	if orderNo != "" {
		existingTicket, err := c.ticketRepo.FindByOrderNo(orderNo)
		if err == nil && existingTicket != nil && existingTicket.ID > 0 {
			logger.Info("[DLQ] Ghost order resolved: order already exists in DB, skipping rollback to prevent overselling",
				"order_no", orderNo, "ticket_id", existingTicket.ID)

			_ = c.dlqRepo.Create(&db.DLQRecord{
				Topic:        TicketOrderDLQTopic,
				OrderNo:      orderNo,
				UserID:       ticketMsg.UserID,
				EventID:      ticketMsg.EventID,
				ShowID:       ticketMsg.ShowID,
				TicketTypeID: ticketMsg.TicketTypeID,
				Quantity:     ticketMsg.Quantity,
				Payload:      string(value),
				ErrorMessage: "message timed out in primary consumer but successfully written to database",
				Status:       "already_succeeded",
			})
			return nil
		}
	}

	// 3. 订单确未生成，安全回滚 Redis 预扣库存与用户限购配额
	if c.redis != nil {
		activityID := fmt.Sprintf("ticket:%d", ticketMsg.EventID)
		if ticketMsg.ShowID > 0 {
			activityID = fmt.Sprintf("ticket:%d:show:%d", ticketMsg.EventID, ticketMsg.ShowID)
		}

		_ = c.redis.SeckillRollbackWithQuantity(ctx, activityID,
			fmt.Sprint(ticketMsg.TicketTypeID), fmt.Sprint(ticketMsg.UserID), ticketMsg.Quantity)

		// 删除挂起的幂等 Key，释放用户重试通道
		_ = c.redis.Client().Del(ctx, idempotentKey).Err()

		// 写入 30 分钟轮询兜底失败结果
		if orderNo != "" {
			failedResult := map[string]interface{}{
				"status":    "failed",
				"message":   "出票超时或失败，已自动退还库存与限额",
				"order_no":  orderNo,
				"timestamp": time.Now().Unix(),
			}
			data, _ := json.Marshal(failedResult)
			_ = c.redis.Client().Set(ctx, fmt.Sprintf("ticket:result:%s", orderNo), data, 30*time.Minute).Err()
		}
	}

	// 4. 发送 WebSocket 失败回滚通知给前端
	c.sendResult(ticketMsg.UserID, 0, "failed", "出票超时或失败，已自动退还库存与限额", orderNo, "")

	// 5. 写入死信审计记录表
	now := time.Now()
	record := &db.DLQRecord{
		Topic:         TicketOrderDLQTopic,
		OrderNo:       orderNo,
		UserID:        ticketMsg.UserID,
		EventID:       ticketMsg.EventID,
		ShowID:        ticketMsg.ShowID,
		TicketTypeID:  ticketMsg.TicketTypeID,
		Quantity:      ticketMsg.Quantity,
		Payload:       string(value),
		ErrorMessage:  "primary consumer retries exhausted; safely compensated and rolled back",
		Status:        "compensated",
		CompensatedAt: &now,
	}

	if err := c.dlqRepo.Create(record); err != nil {
		logger.Error("[DLQ] Failed to persist DLQ record", "error", err)
	}

	logger.Info("[DLQ] Message compensation completed successfully",
		"user_id", ticketMsg.UserID, "order_no", orderNo)
	return nil
}

// sendResult 通过 WebSocket 广播处理结果
func (c *DLQConsumer) sendResult(userID uint, ticketID uint, status, message, orderNo, ticketType string) {
	if c.wsHub == nil {
		return
	}

	result := ws.WSMessage{
		Type: "ticket_result",
		Payload: ws.TicketResultPayload{
			TicketID:   ticketID,
			UserID:     userID,
			Status:     status,
			Message:    message,
			OrderNo:    orderNo,
			TicketType: ticketType,
			Timestamp:  time.Now().Unix(),
		},
	}

	data, err := json.Marshal(result)
	if err != nil {
		return
	}

	c.wsHub.SendToUser(fmt.Sprint(userID), data)
}
