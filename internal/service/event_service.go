package service

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"

	"golang.org/x/sync/singleflight"

	"order-system/internal/pkg/constants"
	"order-system/internal/pkg/db"
	"order-system/internal/pkg/redis/pkgredis"
	"order-system/internal/repository"
)

type EventService struct {
	eventRepo      repository.EventRepository
	ticketTypeRepo repository.TicketTypeRepository
	redis          *pkgredis.RedisClientWrapper
	sfGroup        singleflight.Group
}

func NewEventService(eventRepo repository.EventRepository, ticketTypeRepo repository.TicketTypeRepository, redis *pkgredis.RedisClientWrapper) *EventService {
	return &EventService{
		eventRepo:      eventRepo,
		ticketTypeRepo: ticketTypeRepo,
		redis:          redis,
	}
}

type CreateEventInput struct {
	Title       string
	Description string
	Location    string
	CoverImage  string
	StartTime   time.Time
	EndTime     time.Time
}

type UpdateEventInput struct {
	Title       string
	Description string
	Location    string
	CoverImage  string
	StartTime   time.Time
	EndTime     time.Time
}

type CreateTicketTypeInput struct {
	Name       string
	Price      float64
	Stock      int
	MaxPerUser int
	SortOrder  int
}

type EventOutput struct {
	ID          uint               `json:"id"`
	Title       string             `json:"title"`
	Description string             `json:"description"`
	Location    string             `json:"location"`
	CoverImage  string             `json:"cover_image"`
	StartTime   time.Time          `json:"start_time"`
	EndTime     time.Time          `json:"end_time"`
	Status      string             `json:"status"`
	TotalStock  int                `json:"total_stock"`
	TicketTypes []TicketTypeOutput `json:"ticket_types,omitempty"`
}

type TicketTypeOutput struct {
	ID         uint    `json:"id"`
	Name       string  `json:"name"`
	Price      float64 `json:"price"`
	Stock      int     `json:"stock"`
	MaxPerUser int     `json:"max_per_user"`
	SortOrder  int     `json:"sort_order"`
}

func (s *EventService) invalidateEventCache(id uint) {
	if s.redis == nil {
		return
	}
	ctx := context.Background()
	_ = s.redis.Client().Del(ctx,
		fmt.Sprintf("cache:event:%d", id),
		fmt.Sprintf("cache:event:stock:%d", id),
		"cache:event:list:1:20",
	).Err()
}

func (s *EventService) CreateEvent(input CreateEventInput) (*db.Event, error) {
	if input.EndTime.Before(input.StartTime) {
		return nil, fmt.Errorf("end time must be after start time")
	}

	event := &db.Event{
		Title:       input.Title,
		Description: input.Description,
		Location:    input.Location,
		CoverImage:  input.CoverImage,
		StartTime:   input.StartTime,
		EndTime:     input.EndTime,
		Status:      constants.EventStatusDraft,
	}

	if err := s.eventRepo.Create(event); err != nil {
		return nil, fmt.Errorf("failed to create event: %w", err)
	}

	s.invalidateEventCache(event.ID)
	return event, nil
}

func (s *EventService) UpdateEvent(id uint, input UpdateEventInput) (*db.Event, error) {
	event, err := s.eventRepo.FindByID(id)
	if err != nil || event == nil {
		return nil, fmt.Errorf("event not found")
	}

	if event.Status != constants.EventStatusDraft {
		return nil, fmt.Errorf("can only edit draft events")
	}

	if input.EndTime.Before(input.StartTime) {
		return nil, fmt.Errorf("end time must be after start time")
	}

	event.Title = input.Title
	event.Description = input.Description
	event.Location = input.Location
	event.CoverImage = input.CoverImage
	event.StartTime = input.StartTime
	event.EndTime = input.EndTime

	if err := s.eventRepo.Update(event); err != nil {
		return nil, fmt.Errorf("failed to update event: %w", err)
	}

	s.invalidateEventCache(id)
	return event, nil
}

func (s *EventService) GetEvent(id uint) (*EventOutput, error) {
	ctx := context.Background()
	cacheKey := fmt.Sprintf("cache:event:%d", id)

	// 1. 优先读取 Redis 缓存
	if s.redis != nil {
		if val, err := s.redis.Client().Get(ctx, cacheKey).Result(); err == nil {
			var out EventOutput
			if json.Unmarshal([]byte(val), &out) == nil {
				if out.ID == 0 {
					// 命中空对象占位符，阻断缓存穿透
					return nil, fmt.Errorf("event not found")
				}
				return &out, nil
			}
		}
	}

	// 2. SingleFlight 聚合单机并发回源请求，防止缓存击穿与雪崩
	val, err, _ := s.sfGroup.Do(fmt.Sprintf("event:%d", id), func() (interface{}, error) {
		// Double Check 缓存，避免并发排队后重复回源
		if s.redis != nil {
			if v, err := s.redis.Client().Get(ctx, cacheKey).Result(); err == nil {
				var out EventOutput
				if json.Unmarshal([]byte(v), &out) == nil {
					if out.ID == 0 {
						return nil, fmt.Errorf("event not found")
					}
					return &out, nil
				}
			}
		}

		event, err := s.eventRepo.FindByID(id)
		if err != nil || event == nil {
			// 空值缓存 5 秒，彻底解决恶意 ID / 不存在活动打爆数据库的缓存穿透问题
			if s.redis != nil {
				nullBytes, _ := json.Marshal(EventOutput{ID: 0})
				_ = s.redis.Client().Set(ctx, cacheKey, nullBytes, 5*time.Second).Err()
			}
			return nil, fmt.Errorf("event not found")
		}

		ticketTypes, err := s.ticketTypeRepo.FindByEventID(id)
		if err != nil {
			return nil, fmt.Errorf("failed to get ticket types: %w", err)
		}

		output := &EventOutput{
			ID:          event.ID,
			Title:       event.Title,
			Description: event.Description,
			Location:    event.Location,
			CoverImage:  event.CoverImage,
			StartTime:   event.StartTime,
			EndTime:     event.EndTime,
			Status:      event.Status,
			TotalStock:  event.TotalStock,
		}

		for _, tt := range ticketTypes {
			output.TicketTypes = append(output.TicketTypes, TicketTypeOutput{
				ID:         tt.ID,
				Name:       tt.Name,
				Price:      tt.Price,
				Stock:      tt.Stock,
				MaxPerUser: tt.MaxPerUser,
				SortOrder:  tt.SortOrder,
			})
		}

		// 写入 Redis 缓存，TTL 基础 30s + 0~5s 动态 Jitter 防雪崩
		if s.redis != nil {
			jitter := time.Duration(rand.IntN(5)) * time.Second
			if data, err := json.Marshal(output); err == nil {
				_ = s.redis.Client().Set(ctx, cacheKey, data, 30*time.Second+jitter).Err()
			}
		}

		return output, nil
	})

	if err != nil {
		return nil, err
	}
	return val.(*EventOutput), nil
}

func (s *EventService) ListEvents(page, limit int) ([]EventOutput, int64, error) {
	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	// 针对首页热门列表 (page=1, limit=20)，启用 SingleFlight 聚合并发
	if page == 1 && limit == 20 {
		ctx := context.Background()
		cacheKey := "cache:event:list:1:20"
		type listResult struct {
			Events []EventOutput `json:"events"`
			Total  int64         `json:"total"`
		}

		if s.redis != nil {
			if val, err := s.redis.Client().Get(ctx, cacheKey).Result(); err == nil {
				var cached listResult
				if json.Unmarshal([]byte(val), &cached) == nil {
					return cached.Events, cached.Total, nil
				}
			}
		}

		val, err, _ := s.sfGroup.Do("event_list:1:20", func() (interface{}, error) {
			events, total, err := s.eventRepo.FindAll(page, limit)
			if err != nil {
				return nil, err
			}

			output := make([]EventOutput, 0, len(events))
			for _, event := range events {
				output = append(output, EventOutput{
					ID:          event.ID,
					Title:       event.Title,
					Description: event.Description,
					Location:    event.Location,
					CoverImage:  event.CoverImage,
					StartTime:   event.StartTime,
					EndTime:     event.EndTime,
					Status:      event.Status,
					TotalStock:  event.TotalStock,
				})
			}

			res := listResult{Events: output, Total: total}
			if s.redis != nil {
				if data, err := json.Marshal(res); err == nil {
					_ = s.redis.Client().Set(ctx, cacheKey, data, 10*time.Second).Err()
				}
			}
			return res, nil
		})

		if err != nil {
			return nil, 0, err
		}
		res := val.(listResult)
		return res.Events, res.Total, nil
	}

	events, total, err := s.eventRepo.FindAll(page, limit)
	if err != nil {
		return nil, 0, err
	}

	output := make([]EventOutput, 0, len(events))
	for _, event := range events {
		output = append(output, EventOutput{
			ID:          event.ID,
			Title:       event.Title,
			Description: event.Description,
			Location:    event.Location,
			CoverImage:  event.CoverImage,
			StartTime:   event.StartTime,
			EndTime:     event.EndTime,
			Status:      event.Status,
			TotalStock:  event.TotalStock,
		})
	}

	return output, total, nil
}

func (s *EventService) PublishEvent(id uint) error {
	event, err := s.eventRepo.FindByID(id)
	if err != nil || event == nil {
		return fmt.Errorf("event not found")
	}

	if err := constants.IsValidEventTransition(event.Status, constants.EventStatusOnSale); err != nil {
		return err
	}

	ticketTypes, err := s.ticketTypeRepo.FindByEventID(id)
	if err != nil {
		return fmt.Errorf("failed to get ticket types: %w", err)
	}

	if len(ticketTypes) == 0 {
		return fmt.Errorf("event must have at least one ticket type")
	}

	totalStock := 0
	for _, tt := range ticketTypes {
		totalStock += tt.Stock
	}

	if err := s.eventRepo.UpdateStatus(id, constants.EventStatusOnSale); err != nil {
		return fmt.Errorf("failed to publish event: %w", err)
	}

	if err := s.eventRepo.UpdateTotalStock(id, totalStock); err != nil {
		return fmt.Errorf("failed to update total stock: %w", err)
	}

	// 初始化 Redis 库存（若启用了 Redis）
	if s.redis != nil {
		ctx := context.Background()
		activityID := fmt.Sprintf("ticket:%d", id)
		for _, tt := range ticketTypes {
			if err := s.redis.InitSeckillStock(ctx, activityID, fmt.Sprint(tt.ID), tt.Stock); err != nil {
				return fmt.Errorf("failed to init redis stock for ticket type %d: %w", tt.ID, err)
			}
		}
	}

	s.invalidateEventCache(id)
	_ = s.PrewarmEvent(id)
	return nil
}

// PrewarmEvent 显式预热活动元数据与读缓存（防开售瞬间 0 秒冷启动雪崩）
func (s *EventService) PrewarmEvent(id uint) error {
	event, err := s.eventRepo.FindByID(id)
	if err != nil || event == nil {
		return fmt.Errorf("event not found")
	}

	ticketTypes, err := s.ticketTypeRepo.FindByEventID(id)
	if err != nil {
		return err
	}

	ctx := context.Background()
	// 1. 预热活动与票种元数据进 Redis
	if s.redis != nil {
		eventMeta := map[string]interface{}{"id": event.ID, "status": event.Status}
		eventData, _ := json.Marshal(eventMeta)
		_ = s.redis.Client().Set(ctx, fmt.Sprintf("meta:event:%d", id), eventData, 24*time.Hour).Err()

		for _, tt := range ticketTypes {
			ttMeta := map[string]interface{}{"id": tt.ID, "event_id": tt.EventID, "max_per_user": tt.MaxPerUser}
			ttData, _ := json.Marshal(ttMeta)
			_ = s.redis.Client().Set(ctx, fmt.Sprintf("meta:ticket_type:%d", tt.ID), ttData, 24*time.Hour).Err()
		}
	}

	// 2. 预热读缓存 (GetEvent / GetEventStock)
	_, _ = s.GetEvent(id)
	_, _ = s.GetEventStock(id)

	return nil
}

func (s *EventService) UnpublishEvent(id uint) error {
	event, err := s.eventRepo.FindByID(id)
	if err != nil || event == nil {
		return fmt.Errorf("event not found")
	}

	if err := constants.IsValidEventTransition(event.Status, constants.EventStatusOffSale); err != nil {
		return err
	}

	if err := s.eventRepo.UpdateStatus(id, constants.EventStatusOffSale); err != nil {
		return err
	}
	s.invalidateEventCache(id)
	return nil
}

func (s *EventService) EndEvent(id uint) error {
	event, err := s.eventRepo.FindByID(id)
	if err != nil || event == nil {
		return fmt.Errorf("event not found")
	}

	if err := constants.IsValidEventTransition(event.Status, constants.EventStatusEnded); err != nil {
		return err
	}

	if err := s.eventRepo.UpdateStatus(id, constants.EventStatusEnded); err != nil {
		return err
	}
	s.invalidateEventCache(id)
	return nil
}

func (s *EventService) CreateTicketType(eventID uint, input CreateTicketTypeInput) (*db.TicketType, error) {
	event, err := s.eventRepo.FindByID(eventID)
	if err != nil || event == nil {
		return nil, fmt.Errorf("event not found")
	}

	if event.Status != constants.EventStatusDraft {
		return nil, fmt.Errorf("can only add ticket types to draft events")
	}

	if input.Price < 0 {
		return nil, fmt.Errorf("price must be non-negative")
	}

	if input.Stock < 0 {
		return nil, fmt.Errorf("stock must be non-negative")
	}

	tt := &db.TicketType{
		EventID:    eventID,
		Name:       input.Name,
		Price:      input.Price,
		Stock:      input.Stock,
		MaxPerUser: input.MaxPerUser,
		SortOrder:  input.SortOrder,
	}

	if tt.MaxPerUser <= 0 {
		tt.MaxPerUser = 1
	}

	if err := s.ticketTypeRepo.Create(tt); err != nil {
		return nil, fmt.Errorf("failed to create ticket type: %w", err)
	}

	s.invalidateEventCache(eventID)
	return tt, nil
}

func (s *EventService) UpdateTicketType(id uint, input CreateTicketTypeInput) (*db.TicketType, error) {
	tt, err := s.ticketTypeRepo.FindByID(id)
	if err != nil || tt == nil {
		return nil, fmt.Errorf("ticket type not found")
	}

	event, err := s.eventRepo.FindByID(tt.EventID)
	if err != nil || event == nil {
		return nil, fmt.Errorf("event not found")
	}

	if event.Status != constants.EventStatusDraft {
		return nil, fmt.Errorf("can only edit ticket types of draft events")
	}

	tt.Name = input.Name
	tt.Price = input.Price
	tt.Stock = input.Stock
	tt.MaxPerUser = input.MaxPerUser
	tt.SortOrder = input.SortOrder

	if tt.MaxPerUser <= 0 {
		tt.MaxPerUser = 1
	}

	if err := s.ticketTypeRepo.Update(tt); err != nil {
		return nil, fmt.Errorf("failed to update ticket type: %w", err)
	}

	s.invalidateEventCache(tt.EventID)
	return tt, nil
}

func (s *EventService) DeleteTicketType(id uint) error {
	tt, err := s.ticketTypeRepo.FindByID(id)
	if err != nil || tt == nil {
		return fmt.Errorf("ticket type not found")
	}

	event, err := s.eventRepo.FindByID(tt.EventID)
	if err != nil || event == nil {
		return fmt.Errorf("event not found")
	}

	if event.Status != constants.EventStatusDraft {
		return fmt.Errorf("can only delete ticket types of draft events")
	}

	if err := s.ticketTypeRepo.Delete(id); err != nil {
		return err
	}

	s.invalidateEventCache(tt.EventID)
	return nil
}

func (s *EventService) GetEventStock(id uint) (map[string]int, error) {
	ctx := context.Background()
	cacheKey := fmt.Sprintf("cache:event:stock:%d", id)

	if s.redis != nil {
		if val, err := s.redis.Client().Get(ctx, cacheKey).Result(); err == nil {
			var stock map[string]int
			if json.Unmarshal([]byte(val), &stock) == nil {
				return stock, nil
			}
		}
	}

	val, err, _ := s.sfGroup.Do(fmt.Sprintf("event_stock:%d", id), func() (interface{}, error) {
		event, err := s.eventRepo.FindByID(id)
		if err != nil || event == nil {
			return nil, fmt.Errorf("event not found")
		}

		ticketTypes, err := s.ticketTypeRepo.FindByEventID(id)
		if err != nil {
			return nil, fmt.Errorf("failed to get ticket types: %w", err)
		}

		stock := make(map[string]int)
		for _, tt := range ticketTypes {
			stock[fmt.Sprint(tt.ID)] = tt.Stock
		}

		// 短 TTL (2s) 缓存，保障高频刷新的极速响应且兼顾准实时性
		if s.redis != nil {
			if data, err := json.Marshal(stock); err == nil {
				_ = s.redis.Client().Set(ctx, cacheKey, data, 2*time.Second).Err()
			}
		}

		return stock, nil
	})

	if err != nil {
		return nil, err
	}
	return val.(map[string]int), nil
}
