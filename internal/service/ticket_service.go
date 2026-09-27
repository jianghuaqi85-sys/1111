package service

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"

	"order-system/internal/mq"
	"order-system/internal/pkg/constants"
	"order-system/internal/pkg/db"
	"order-system/internal/pkg/redis/pkgredis"
	"order-system/internal/repository"
)

type EventMeta struct {
	ID     uint   `json:"id"`
	Status string `json:"status"`
}

type TicketTypeMeta struct {
	ID         uint `json:"id"`
	EventID    uint `json:"event_id"`
	MaxPerUser int  `json:"max_per_user"`
}

type TicketService struct {
	db             *gorm.DB
	redis          *pkgredis.RedisClientWrapper
	producer       TicketPublisher
	ticketRepo     repository.TicketRepository
	ticketTypeRepo repository.TicketTypeRepository
	eventRepo      repository.EventRepository

	// 本地内存元数据与熔断状态缓存
	eventMetaCache      sync.Map // key: uint (eventID) -> *EventMeta
	ticketTypeMetaCache sync.Map // key: uint (ticketTypeID) -> *TicketTypeMeta
	soldOutMap          sync.Map // key: string (stockKey) -> time.Time (soldOutUntil)
	sfGroup             singleflight.Group
}

func NewTicketService(
	db *gorm.DB,
	redis *pkgredis.RedisClientWrapper,
	producer TicketPublisher,
	ticketRepo repository.TicketRepository,
	ticketTypeRepo repository.TicketTypeRepository,
	eventRepo repository.EventRepository,
) *TicketService {
	return &TicketService{
		db:             db,
		redis:          redis,
		producer:       producer,
		ticketRepo:     ticketRepo,
		ticketTypeRepo: ticketTypeRepo,
		eventRepo:      eventRepo,
	}
}

type PurchaseTicketInput struct {
	UserID       uint
	EventID      uint
	ShowID       uint
	TicketTypeID uint
	Quantity     int
}

type TicketResult struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	OrderNo string `json:"order_no,omitempty"`
}

type TicketOutput struct {
	ID         uint    `json:"id"`
	OrderNo    string  `json:"order_no"`
	EventID    uint    `json:"event_id"`
	TicketName string  `json:"ticket_name"`
	Quantity   int     `json:"quantity"`
	TotalPrice float64 `json:"total_price"`
	Status     string  `json:"status"`
	QRCode     string  `json:"qr_code,omitempty"`
	CreatedAt  string  `json:"created_at"`
}

var (
	ErrTicketSoldOut   = fmt.Errorf("已售罄")
	ErrTicketDuplicate = fmt.Errorf("您已购买过该票种")
	ErrEventNotOnSale  = fmt.Errorf("活动未在售票")
	ErrEventNotStarted = fmt.Errorf("活动已结束")
)

// getEventMeta 获取活动元数据（内存 -> Redis -> SingleFlight DB 回源，主写路径 0 DB 击穿）
func (s *TicketService) getEventMeta(eventID uint) (*EventMeta, error) {
	if v, ok := s.eventMetaCache.Load(eventID); ok {
		return v.(*EventMeta), nil
	}

	val, err, _ := s.sfGroup.Do(fmt.Sprintf("meta_event:%d", eventID), func() (interface{}, error) {
		ctx := context.Background()
		cacheKey := fmt.Sprintf("meta:event:%d", eventID)

		if s.redis != nil {
			if data, err := s.redis.Client().Get(ctx, cacheKey).Result(); err == nil {
				var meta EventMeta
				if json.Unmarshal([]byte(data), &meta) == nil {
					s.eventMetaCache.Store(eventID, &meta)
					return &meta, nil
				}
			}
		}

		if s.eventRepo == nil {
			return nil, fmt.Errorf("event repo not configured")
		}

		event, err := s.eventRepo.FindByID(eventID)
		if err != nil || event == nil {
			return nil, fmt.Errorf("活动不存在")
		}

		meta := &EventMeta{
			ID:     event.ID,
			Status: event.Status,
		}

		s.eventMetaCache.Store(eventID, meta)
		if s.redis != nil {
			if bytes, err := json.Marshal(meta); err == nil {
				_ = s.redis.Client().Set(ctx, cacheKey, bytes, 24*time.Hour).Err()
			}
		}
		return meta, nil
	})

	if err != nil {
		return nil, err
	}
	return val.(*EventMeta), nil
}

// getTicketTypeMeta 获取票种元数据（内存 -> Redis -> SingleFlight DB 回源）
func (s *TicketService) getTicketTypeMeta(ticketTypeID uint) (*TicketTypeMeta, error) {
	if v, ok := s.ticketTypeMetaCache.Load(ticketTypeID); ok {
		return v.(*TicketTypeMeta), nil
	}

	val, err, _ := s.sfGroup.Do(fmt.Sprintf("meta_tt:%d", ticketTypeID), func() (interface{}, error) {
		ctx := context.Background()
		cacheKey := fmt.Sprintf("meta:ticket_type:%d", ticketTypeID)

		if s.redis != nil {
			if data, err := s.redis.Client().Get(ctx, cacheKey).Result(); err == nil {
				var meta TicketTypeMeta
				if json.Unmarshal([]byte(data), &meta) == nil {
					s.ticketTypeMetaCache.Store(ticketTypeID, &meta)
					return &meta, nil
				}
			}
		}

		if s.ticketTypeRepo == nil {
			return nil, fmt.Errorf("ticket type repo not configured")
		}

		tt, err := s.ticketTypeRepo.FindByID(ticketTypeID)
		if err != nil || tt == nil {
			return nil, fmt.Errorf("票种不存在")
		}

		meta := &TicketTypeMeta{
			ID:         tt.ID,
			EventID:    tt.EventID,
			MaxPerUser: tt.MaxPerUser,
		}

		s.ticketTypeMetaCache.Store(ticketTypeID, meta)
		if s.redis != nil {
			if bytes, err := json.Marshal(meta); err == nil {
				_ = s.redis.Client().Set(ctx, cacheKey, bytes, 24*time.Hour).Err()
			}
		}
		return meta, nil
	})

	if err != nil {
		return nil, err
	}
	return val.(*TicketTypeMeta), nil
}

// PrewarmEvent 活动大促前置全量预热（加载元数据进内存/Redis，重置熔断标记）
func (s *TicketService) PrewarmEvent(eventID uint) error {
	ctx := context.Background()
	event, err := s.eventRepo.FindByID(eventID)
	if err != nil || event == nil {
		return fmt.Errorf("event not found")
	}

	eventMeta := &EventMeta{ID: event.ID, Status: event.Status}
	s.eventMetaCache.Store(eventID, eventMeta)
	if s.redis != nil {
		data, _ := json.Marshal(eventMeta)
		_ = s.redis.Client().Set(ctx, fmt.Sprintf("meta:event:%d", eventID), data, 24*time.Hour).Err()
	}

	ticketTypes, err := s.ticketTypeRepo.FindByEventID(eventID)
	if err != nil {
		return err
	}

	for _, tt := range ticketTypes {
		ttMeta := &TicketTypeMeta{ID: tt.ID, EventID: tt.EventID, MaxPerUser: tt.MaxPerUser}
		s.ticketTypeMetaCache.Store(tt.ID, ttMeta)
		if s.redis != nil {
			data, _ := json.Marshal(ttMeta)
			_ = s.redis.Client().Set(ctx, fmt.Sprintf("meta:ticket_type:%d", tt.ID), data, 24*time.Hour).Err()
		}

		// 清理此票种在当前实例的历史熔断标记
		s.soldOutMap.Delete(fmt.Sprintf("ticket:%d:%d", eventID, tt.ID))
	}

	return nil
}

func (s *TicketService) PurchaseTicket(ctx context.Context, input *PurchaseTicketInput) (*TicketResult, error) {
	// 秒杀 key 维度：有 ShowID 时按 Show 隔离库存，否则按 Event 隔离
	var activityID string
	if input.ShowID > 0 {
		activityID = fmt.Sprintf("ticket:%d:show:%d", input.EventID, input.ShowID)
	} else {
		activityID = fmt.Sprintf("ticket:%d", input.EventID)
	}
	stockKey := fmt.Sprintf("%s:%d", activityID, input.TicketTypeID)

	// 1. 本地内存滑动软 TTL 售罄熔断拦截 (Fast Drop: < 1 微秒，0 网络 IO，0 Redis，0 DB)
	if val, ok := s.soldOutMap.Load(stockKey); ok {
		if until, ok := val.(time.Time); ok && time.Now().Before(until) {
			return nil, ErrTicketSoldOut
		}
	}

	// 2. 进程内纳秒级元数据校验 (0 数据库查询，彻底消灭 DB 击穿)
	eventMeta, err := s.getEventMeta(input.EventID)
	if err != nil || eventMeta == nil {
		return nil, fmt.Errorf("活动不存在")
	}

	if eventMeta.Status != constants.EventStatusOnSale {
		return nil, ErrEventNotOnSale
	}

	ticketTypeMeta, err := s.getTicketTypeMeta(input.TicketTypeID)
	if err != nil || ticketTypeMeta == nil {
		return nil, fmt.Errorf("票种不存在")
	}

	if ticketTypeMeta.EventID != input.EventID {
		return nil, fmt.Errorf("票种不属于该活动")
	}

	if input.Quantity > ticketTypeMeta.MaxPerUser {
		return nil, fmt.Errorf("超出每用户限购数量 %d", ticketTypeMeta.MaxPerUser)
	}

	// 3. Redis Lua 原子扣减与排重限额
	result, err := s.redis.SeckillDeductWithQuantity(ctx, activityID,
		fmt.Sprint(input.TicketTypeID), fmt.Sprint(input.UserID), input.Quantity, ticketTypeMeta.MaxPerUser)
	if err != nil {
		return nil, fmt.Errorf("购票失败: %w", err)
	}

	switch result {
	case -1:
		// 置位 1.5 秒本地滑动售罄软熔断，抵挡后续海量无效请求冲击 Redis；1.5秒后自愈探活防止超时回滚库存误杀
		s.soldOutMap.Store(stockKey, time.Now().Add(1500*time.Millisecond))
		return nil, ErrTicketSoldOut
	case -2:
		return nil, ErrTicketDuplicate
	}

	// 4. 异步推送 MQ 进入订单削峰履约链路
	orderMsg := mq.NewTicketMessageWithShow(input.UserID, input.EventID, input.ShowID, input.TicketTypeID, input.Quantity)
	if err := s.producer.PublishTicket(ctx, orderMsg); err != nil {
		s.redis.SeckillRollbackWithQuantity(ctx, activityID,
			fmt.Sprint(input.TicketTypeID), fmt.Sprint(input.UserID), input.Quantity)
		return nil, fmt.Errorf("下单失败: %w", err)
	}

	return &TicketResult{
		Status:  "queued",
		Message: "排队中，请稍候...",
	}, nil
}

func (s *TicketService) GetMyTickets(userID uint, page, limit int) ([]TicketOutput, int64, error) {
	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 10
	}
	if limit > 100 {
		limit = 100
	}

	tickets, total, err := s.ticketRepo.FindByUserID(userID, page, limit)
	if err != nil {
		return nil, 0, err
	}

	// 批量加载 TicketType，避免 N+1 查询
	ticketTypeIDs := make([]uint, 0, len(tickets))
	seen := make(map[uint]bool)
	for _, ticket := range tickets {
		if !seen[ticket.TicketTypeID] {
			ticketTypeIDs = append(ticketTypeIDs, ticket.TicketTypeID)
			seen[ticket.TicketTypeID] = true
		}
	}

	ticketTypeMap := make(map[uint]string)
	if len(ticketTypeIDs) > 0 {
		tts, _ := s.ticketTypeRepo.FindByIDs(ticketTypeIDs)
		for _, tt := range tts {
			ticketTypeMap[tt.ID] = tt.Name
		}
	}

	output := make([]TicketOutput, 0, len(tickets))
	for _, ticket := range tickets {
		output = append(output, TicketOutput{
			ID:         ticket.ID,
			OrderNo:    ticket.OrderNo,
			EventID:    ticket.EventID,
			TicketName: ticketTypeMap[ticket.TicketTypeID],
			Quantity:   ticket.Quantity,
			TotalPrice: ticket.TotalPrice,
			Status:     ticket.Status,
			QRCode:     ticket.QRCode,
			CreatedAt:  ticket.CreatedAt.Format("2006-01-02 15:04:05"),
		})
	}

	return output, total, nil
}

func (s *TicketService) GetTicketDetail(userID, ticketID uint) (*TicketOutput, error) {
	ticket, err := s.ticketRepo.FindByID(ticketID)
	if err != nil || ticket == nil {
		return nil, fmt.Errorf("票务不存在")
	}

	if ticket.UserID != userID {
		return nil, fmt.Errorf("access denied")
	}

	tt, _ := s.ticketTypeRepo.FindByID(ticket.TicketTypeID)
	ticketName := ""
	if tt != nil {
		ticketName = tt.Name
	}

	return &TicketOutput{
		ID:         ticket.ID,
		OrderNo:    ticket.OrderNo,
		EventID:    ticket.EventID,
		TicketName: ticketName,
		Quantity:   ticket.Quantity,
		TotalPrice: ticket.TotalPrice,
		Status:     ticket.Status,
		QRCode:     ticket.QRCode,
		CreatedAt:  ticket.CreatedAt.Format("2006-01-02 15:04:05"),
	}, nil
}

func (s *TicketService) PayTicket(userID, ticketID uint) error {
	ticket, err := s.ticketRepo.FindByID(ticketID)
	if err != nil || ticket == nil {
		return fmt.Errorf("票务不存在")
	}

	if ticket.UserID != userID {
		return fmt.Errorf("access denied")
	}

	if err := constants.IsValidTicketTransition(ticket.Status, constants.TicketStatusPaid); err != nil {
		return err
	}

	updated, err := s.ticketRepo.UpdateStatusWithCondition(ticketID, ticket.Status, constants.TicketStatusPaid)
	if err != nil {
		return err
	}
	if !updated {
		return fmt.Errorf("票务状态已改变，支付失败")
	}
	return nil
}

func (s *TicketService) CancelTicket(ctx context.Context, userID, ticketID uint) error {
	// 先查询票务（事务外做权限和状态校验）
	ticket, err := s.ticketRepo.FindByID(ticketID)
	if err != nil || ticket == nil {
		return fmt.Errorf("票务不存在")
	}

	if ticket.UserID != userID {
		return fmt.Errorf("access denied")
	}

	if err := constants.IsValidTicketTransition(ticket.Status, constants.TicketStatusCancelled); err != nil {
		return err
	}

	// 使用事务保证状态更新和库存回滚的原子性（基于当前状态的乐观锁）
	err = s.db.Transaction(func(tx *gorm.DB) error {
		// 乐观锁更新票务状态
		result := tx.Model(&db.Ticket{}).Where("id = ? AND status = ?", ticketID, ticket.Status).
			Update("status", constants.TicketStatusCancelled)
		if result.Error != nil {
			return fmt.Errorf("failed to update ticket status: %w", result.Error)
		}
		if result.RowsAffected == 0 {
			return fmt.Errorf("票务状态已改变，取消失败")
		}

		// 回滚数据库库存（原子增加）
		result = tx.Model(&db.TicketType{}).Where("id = ?", ticket.TicketTypeID).
			Update("stock", gorm.Expr("stock + ?", ticket.Quantity))
		if result.Error != nil {
			return fmt.Errorf("failed to rollback stock: %w", result.Error)
		}

		return nil
	})

	if err != nil {
		return err
	}

	// 事务成功后回滚 Redis 库存（最终一致性可接受）
	// 使用与购买时相同的 key 维度
	var activityID string
	if ticket.ShowID > 0 {
		activityID = fmt.Sprintf("ticket:%d:show:%d", ticket.EventID, ticket.ShowID)
	} else {
		activityID = fmt.Sprintf("ticket:%d", ticket.EventID)
	}
	s.redis.SeckillRollbackWithQuantity(ctx, activityID,
		fmt.Sprint(ticket.TicketTypeID), fmt.Sprint(userID), ticket.Quantity)

	return nil
}

func (s *TicketService) UseTicket(userID, ticketID uint) error {
	ticket, err := s.ticketRepo.FindByID(ticketID)
	if err != nil || ticket == nil {
		return fmt.Errorf("票务不存在")
	}

	if ticket.UserID != userID {
		return fmt.Errorf("access denied")
	}

	if err := constants.IsValidTicketTransition(ticket.Status, constants.TicketStatusUsed); err != nil {
		return err
	}

	updated, err := s.ticketRepo.UpdateStatusWithCondition(ticketID, ticket.Status, constants.TicketStatusUsed)
	if err != nil {
		return err
	}
	if !updated {
		return fmt.Errorf("票务状态已改变，核销失败")
	}
	return nil
}

func (s *TicketService) GetTicketByOrderNo(userID uint, orderNo string) (*TicketOutput, error) {
	ticket, err := s.ticketRepo.FindByOrderNo(orderNo)
	if err != nil || ticket == nil {
		return nil, fmt.Errorf("订单不存在")
	}

	if ticket.UserID != userID {
		return nil, fmt.Errorf("access denied")
	}

	tt, _ := s.ticketTypeRepo.FindByID(ticket.TicketTypeID)
	ticketName := ""
	if tt != nil {
		ticketName = tt.Name
	}

	return &TicketOutput{
		ID:         ticket.ID,
		OrderNo:    ticket.OrderNo,
		EventID:    ticket.EventID,
		TicketName: ticketName,
		Quantity:   ticket.Quantity,
		TotalPrice: ticket.TotalPrice,
		Status:     ticket.Status,
		QRCode:     ticket.QRCode,
		CreatedAt:  ticket.CreatedAt.Format("2006-01-02 15:04:05"),
	}, nil
}

