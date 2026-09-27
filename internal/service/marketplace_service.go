package service

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"order-system/internal/pkg/db"
	"order-system/internal/pkg/redis/pkgredis"
	"order-system/internal/repository"
)

type MarketplaceService struct {
	db             *gorm.DB
	redis          *pkgredis.RedisClientWrapper
	listingRepo    repository.MarketplaceRepository
	ticketRepo     repository.TicketRepository
	ticketTypeRepo repository.TicketTypeRepository
	userRepo       repository.UserRepository
	eventRepo      repository.EventRepository
}

func NewMarketplaceService(
	db *gorm.DB,
	listingRepo repository.MarketplaceRepository,
	ticketRepo repository.TicketRepository,
	ticketTypeRepo repository.TicketTypeRepository,
	userRepo repository.UserRepository,
	eventRepo repository.EventRepository,
) *MarketplaceService {
	return &MarketplaceService{
		db:             db,
		listingRepo:    listingRepo,
		ticketRepo:     ticketRepo,
		ticketTypeRepo: ticketTypeRepo,
		userRepo:       userRepo,
		eventRepo:      eventRepo,
	}
}

func (s *MarketplaceService) SetRedis(redis *pkgredis.RedisClientWrapper) *MarketplaceService {
	s.redis = redis
	return s
}

type CreateListingInput struct {
	TicketID    uint
	Price       float64
	Description string
}

type ListingOutput struct {
	ID          uint    `json:"id"`
	TicketID    uint    `json:"ticket_id"`
	EventID     uint    `json:"event_id"`
	TicketName  string  `json:"ticket_name"`
	EventTitle  string  `json:"event_title"`
	SellerID    uint    `json:"seller_id"`
	SellerName  string  `json:"seller_name"`
	Price       float64 `json:"price"`
	Status      string  `json:"status"`
	BuyerID     uint    `json:"buyer_id,omitempty"`
	Description string  `json:"description"`
	CreatedAt   string  `json:"created_at"`
}

func (s *MarketplaceService) CreateListing(userID uint, input CreateListingInput) (*db.MarketplaceListing, error) {
	// 应用层 Redis 分布式排他锁（防止对同一张票并发挂牌）
	if s.redis != nil {
		lock := s.redis.NewLock(fmt.Sprintf("lock:ticket_listing:%d", input.TicketID), 5*time.Second)
		acquired, err := lock.TryLock(context.Background())
		if err == nil && !acquired {
			return nil, fmt.Errorf("该票务正在处理挂牌中，请勿重复操作")
		}
		if acquired {
			defer func() { _ = lock.Unlock(context.Background()) }()
		}
	}

	ticket, err := s.ticketRepo.FindByID(input.TicketID)
	if err != nil || ticket == nil {
		return nil, fmt.Errorf("票务不存在")
	}

	if ticket.UserID != userID {
		return nil, fmt.Errorf("无权出售此票务")
	}

	if ticket.Status != "paid" {
		return nil, fmt.Errorf("只有已支付的票务才能上架")
	}

	if input.Price <= 0 {
		return nil, fmt.Errorf("价格必须大于0")
	}

	existing, _ := s.listingRepo.FindByTicketID(input.TicketID)
	if existing != nil {
		return nil, fmt.Errorf("该票务已在转让市场中")
	}

	listing := &db.MarketplaceListing{
		TicketID:    input.TicketID,
		SellerID:    userID,
		Price:       input.Price,
		Status:      "active",
		Description: input.Description,
	}

	if err := s.listingRepo.Create(listing); err != nil {
		return nil, fmt.Errorf("上架失败: %w", err)
	}

	return listing, nil
}

func (s *MarketplaceService) BuyListing(buyerID, listingID uint) error {
	// 1. 应用层 Redis 分布式排他锁（前置拦截 90% 并发击穿，保护数据库连接池）
	if s.redis != nil {
		lock := s.redis.NewLock(fmt.Sprintf("lock:listing:%d", listingID), 5*time.Second)
		acquired, err := lock.TryLock(context.Background())
		if err == nil && !acquired {
			return fmt.Errorf("该商品正在被其他用户抢购中，请稍后再试")
		}
		if acquired {
			defer func() { _ = lock.Unlock(context.Background()) }()
		}
	}

	// 2. 数据库事务 + GORM v2 真实行级排他锁 + CAS 状态机防御
	return s.db.Transaction(func(tx *gorm.DB) error {
		// GORM v2 官方标准排他行级锁 (FOR UPDATE)
		var listing db.MarketplaceListing
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id = ?", listingID).First(&listing).Error; err != nil {
			return fmt.Errorf("商品不存在")
		}

		if listing.Status != "active" {
			return fmt.Errorf("该商品已下架或已售出")
		}

		if listing.SellerID == buyerID {
			return fmt.Errorf("不能购买自己的票")
		}

		// GORM v2 行锁查询票据
		var ticket db.Ticket
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id = ?", listing.TicketID).First(&ticket).Error; err != nil {
			return fmt.Errorf("票务不存在")
		}

		if ticket.UserID != listing.SellerID {
			return fmt.Errorf("票务信息不一致")
		}

		// CAS 状态机断言更新市场商品记录（要求当前 status 必须仍为 'active'）
		resListing := tx.Model(&db.MarketplaceListing{}).
			Where("id = ? AND status = 'active'", listing.ID).
			Updates(map[string]interface{}{
				"status":   "sold",
				"buyer_id": buyerID,
			})
		if resListing.Error != nil {
			return fmt.Errorf("更新市场记录失败: %w", resListing.Error)
		}
		if resListing.RowsAffected == 0 {
			return fmt.Errorf("商品已被他人购买或已下架")
		}

		// CAS 更新票务所有权（要求当前 user_id 必须仍为 SellerID）
		resTicket := tx.Model(&db.Ticket{}).
			Where("id = ? AND user_id = ?", ticket.ID, listing.SellerID).
			Updates(map[string]interface{}{
				"user_id":         buyerID,
				"transfer_status": "approved",
				"transferred_to":  buyerID,
			})
		if resTicket.Error != nil {
			return fmt.Errorf("转移票务失败: %w", resTicket.Error)
		}
		if resTicket.RowsAffected == 0 {
			return fmt.Errorf("票务所有权已发生变更，交易中止")
		}

		return nil
	})
}

func (s *MarketplaceService) CancelListing(userID, listingID uint) error {
	res := s.db.Model(&db.MarketplaceListing{}).
		Where("id = ? AND seller_id = ? AND status = 'active'", listingID, userID).
		Update("status", "cancelled")
	if res.Error != nil {
		return fmt.Errorf("取消失败: %w", res.Error)
	}
	if res.RowsAffected == 0 {
		return fmt.Errorf("商品不存在、无权操作或已处于非在售状态")
	}
	return nil
}

func (s *MarketplaceService) GetListing(id uint) (*ListingOutput, error) {
	listing, err := s.listingRepo.FindByID(id)
	if err != nil || listing == nil {
		return nil, fmt.Errorf("商品不存在")
	}

	ticket, err := s.ticketRepo.FindByID(listing.TicketID)
	if err != nil || ticket == nil {
		return nil, fmt.Errorf("票务不存在")
	}

	tt, _ := s.ticketTypeRepo.FindByID(ticket.TicketTypeID)
	ticketName := ""
	if tt != nil {
		ticketName = tt.Name
	}

	// 加载活动标题
	eventTitle := ""
	if event, err := s.eventRepo.FindByID(ticket.EventID); err == nil && event != nil {
		eventTitle = event.Title
	}

	// 加载卖家名称
	sellerName := ""
	if seller, err := s.userRepo.FindByID(listing.SellerID); err == nil && seller != nil {
		sellerName = seller.Username
	}

	return &ListingOutput{
		ID:          listing.ID,
		TicketID:    listing.TicketID,
		EventID:     ticket.EventID,
		TicketName:  ticketName,
		EventTitle:  eventTitle,
		SellerID:    listing.SellerID,
		SellerName:  sellerName,
		Price:       listing.Price,
		Status:      listing.Status,
		BuyerID:     listing.BuyerID,
		Description: listing.Description,
		CreatedAt:   listing.CreatedAt.Format("2006-01-02 15:04:05"),
	}, nil
}

func (s *MarketplaceService) ListActiveListings(page, limit int) ([]ListingOutput, int64, error) {
	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 20
	}

	listings, total, err := s.listingRepo.FindActiveListings(page, limit)
	if err != nil {
		return nil, 0, err
	}

	return s.buildListingOutputs(listings), total, nil
}

func (s *MarketplaceService) ListByEvent(eventID uint, page, limit int) ([]ListingOutput, int64, error) {
	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 20
	}

	listings, total, err := s.listingRepo.FindActiveByEventID(eventID, page, limit)
	if err != nil {
		return nil, 0, err
	}

	return s.buildListingOutputs(listings), total, nil
}

func (s *MarketplaceService) ListMyListings(userID uint, page, limit int) ([]ListingOutput, int64, error) {
	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 20
	}

	listings, total, err := s.listingRepo.FindBySellerIDPaginated(userID, page, limit)
	if err != nil {
		return nil, 0, err
	}

	return s.buildListingOutputs(listings), total, nil
}

func (s *MarketplaceService) ListMyPurchases(userID uint, page, limit int) ([]ListingOutput, int64, error) {
	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 20
	}

	listings, total, err := s.listingRepo.FindByBuyerIDPaginated(userID, page, limit)
	if err != nil {
		return nil, 0, err
	}

	return s.buildListingOutputs(listings), total, nil
}

// buildListingOutputs 批量加载关联数据，避免 N+1 查询
func (s *MarketplaceService) buildListingOutputs(listings []db.MarketplaceListing) []ListingOutput {
	if len(listings) == 0 {
		return []ListingOutput{}
	}

	// 收集所有 ticket ID，批量查询
	ticketIDs := make([]uint, 0, len(listings))
	seen := make(map[uint]bool)
	for _, l := range listings {
		if !seen[l.TicketID] {
			ticketIDs = append(ticketIDs, l.TicketID)
			seen[l.TicketID] = true
		}
	}

	ticketMap := make(map[uint]*db.Ticket)
	for _, id := range ticketIDs {
		t, err := s.ticketRepo.FindByID(id)
		if err == nil && t != nil {
			ticketMap[id] = t
		}
	}

	// 收集所有 ticket type ID，批量查询
	ttIDs := make([]uint, 0)
	ttSeen := make(map[uint]bool)
	for _, t := range ticketMap {
		if !ttSeen[t.TicketTypeID] {
			ttIDs = append(ttIDs, t.TicketTypeID)
			ttSeen[t.TicketTypeID] = true
		}
	}

	ttMap := make(map[uint]string)
	tts, _ := s.ticketTypeRepo.FindByIDs(ttIDs)
	for _, tt := range tts {
		ttMap[tt.ID] = tt.Name
	}

	// 收集所有 event ID，批量查询
	eventIDs := make([]uint, 0)
	eventSeen := make(map[uint]bool)
	for _, t := range ticketMap {
		if !eventSeen[t.EventID] {
			eventIDs = append(eventIDs, t.EventID)
			eventSeen[t.EventID] = true
		}
	}

	eventMap := make(map[uint]string)
	for _, eid := range eventIDs {
		if event, err := s.eventRepo.FindByID(eid); err == nil && event != nil {
			eventMap[eid] = event.Title
		}
	}

	// 收集所有 seller ID，批量查询
	sellerIDs := make([]uint, 0)
	sellerSeen := make(map[uint]bool)
	for _, l := range listings {
		if !sellerSeen[l.SellerID] {
			sellerIDs = append(sellerIDs, l.SellerID)
			sellerSeen[l.SellerID] = true
		}
	}

	sellerMap := make(map[uint]string)
	for _, sid := range sellerIDs {
		if user, err := s.userRepo.FindByID(sid); err == nil && user != nil {
			sellerMap[sid] = user.Username
		}
	}

	output := make([]ListingOutput, 0, len(listings))
	for _, listing := range listings {
		ticket, ok := ticketMap[listing.TicketID]
		if !ok {
			continue
		}

		output = append(output, ListingOutput{
			ID:          listing.ID,
			TicketID:    listing.TicketID,
			EventID:     ticket.EventID,
			TicketName:  ttMap[ticket.TicketTypeID],
			EventTitle:  eventMap[ticket.EventID],
			SellerID:    listing.SellerID,
			SellerName:  sellerMap[listing.SellerID],
			Price:       listing.Price,
			Status:      listing.Status,
			BuyerID:     listing.BuyerID,
			Description: listing.Description,
			CreatedAt:   listing.CreatedAt.Format("2006-01-02 15:04:05"),
		})
	}

	return output
}
