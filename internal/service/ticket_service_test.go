package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"order-system/internal/pkg/constants"
	"order-system/internal/pkg/db"
	"order-system/internal/repository"
)

type mockTicketRepo struct {
	tickets map[uint]*db.Ticket
	lastID  uint
}

func newMockTicketRepo() *mockTicketRepo {
	return &mockTicketRepo{tickets: make(map[uint]*db.Ticket)}
}

func (m *mockTicketRepo) Create(ticket *db.Ticket) error {
	m.lastID++
	ticket.ID = m.lastID
	ticket.CreatedAt = time.Now()
	m.tickets[ticket.ID] = ticket
	return nil
}

func (m *mockTicketRepo) FindByID(id uint) (*db.Ticket, error) {
	if t, ok := m.tickets[id]; ok {
		return t, nil
	}
	return nil, nil
}

func (m *mockTicketRepo) FindByUserID(userID uint, page, limit int) ([]db.Ticket, int64, error) {
	var res []db.Ticket
	for _, t := range m.tickets {
		if t.UserID == userID {
			res = append(res, *t)
		}
	}
	return res, int64(len(res)), nil
}

func (m *mockTicketRepo) FindByEventID(eventID uint, page, limit int) ([]db.Ticket, int64, error) {
	var res []db.Ticket
	for _, t := range m.tickets {
		if t.EventID == eventID {
			res = append(res, *t)
		}
	}
	return res, int64(len(res)), nil
}

func (m *mockTicketRepo) FindByStatus(status string, page, limit int) ([]db.Ticket, int64, error) {
	var res []db.Ticket
	for _, t := range m.tickets {
		if t.Status == status {
			res = append(res, *t)
		}
	}
	return res, int64(len(res)), nil
}

func (m *mockTicketRepo) FindExpiredReserved(olderThan time.Time, limit int) ([]db.Ticket, error) {
	var res []db.Ticket
	for _, t := range m.tickets {
		if t.Status == constants.TicketStatusReserved && t.CreatedAt.Before(olderThan) {
			res = append(res, *t)
			if len(res) >= limit {
				break
			}
		}
	}
	return res, nil
}

func (m *mockTicketRepo) UpdateStatus(id uint, status string) error {
	if t, ok := m.tickets[id]; ok {
		t.Status = status
		return nil
	}
	return fmt.Errorf("ticket not found")
}

func (m *mockTicketRepo) UpdateStatusWithCondition(id uint, oldStatus, newStatus string) (bool, error) {
	if t, ok := m.tickets[id]; ok {
		if t.Status == oldStatus {
			t.Status = newStatus
			return true, nil
		}
		return false, nil
	}
	return false, fmt.Errorf("ticket not found")
}

func (m *mockTicketRepo) UpdateOwner(id uint, newUserID uint) error {
	if t, ok := m.tickets[id]; ok {
		t.UserID = newUserID
		return nil
	}
	return fmt.Errorf("ticket not found")
}

func (m *mockTicketRepo) UpdateOrderNo(id uint, orderNo string) error {
	if t, ok := m.tickets[id]; ok {
		t.OrderNo = orderNo
		return nil
	}
	return fmt.Errorf("ticket not found")
}

func (m *mockTicketRepo) CountByUserAndTicketType(userID, ticketTypeID uint) (int64, error) {
	var count int64
	for _, t := range m.tickets {
		if t.UserID == userID && t.TicketTypeID == ticketTypeID && t.Status != constants.TicketStatusCancelled {
			count++
		}
	}
	return count, nil
}

func (m *mockTicketRepo) ExistsByOrderNo(orderNo string) (bool, error) {
	for _, t := range m.tickets {
		if t.OrderNo == orderNo {
			return true, nil
		}
	}
	return false, nil
}

func (m *mockTicketRepo) FindByOrderNo(orderNo string) (*db.Ticket, error) {
	for _, t := range m.tickets {
		if t.OrderNo == orderNo {
			return t, nil
		}
	}
	return nil, nil
}

type mockTicketTypeRepo struct {
	types map[uint]*db.TicketType
}

func newMockTicketTypeRepo() *mockTicketTypeRepo {
	return &mockTicketTypeRepo{types: make(map[uint]*db.TicketType)}
}

func (m *mockTicketTypeRepo) Create(tt *db.TicketType) error {
	m.types[tt.ID] = tt
	return nil
}

func (m *mockTicketTypeRepo) FindByID(id uint) (*db.TicketType, error) {
	if tt, ok := m.types[id]; ok {
		return tt, nil
	}
	return nil, nil
}

func (m *mockTicketTypeRepo) FindByIDs(ids []uint) ([]db.TicketType, error) {
	var res []db.TicketType
	for _, id := range ids {
		if tt, ok := m.types[id]; ok {
			res = append(res, *tt)
		}
	}
	return res, nil
}

func (m *mockTicketTypeRepo) FindByEventID(eventID uint) ([]db.TicketType, error) {
	var res []db.TicketType
	for _, tt := range m.types {
		if tt.EventID == eventID {
			res = append(res, *tt)
		}
	}
	return res, nil
}

func (m *mockTicketTypeRepo) Update(tt *db.TicketType) error {
	m.types[tt.ID] = tt
	return nil
}

func (m *mockTicketTypeRepo) Delete(id uint) error {
	delete(m.types, id)
	return nil
}

func (m *mockTicketTypeRepo) UpdateStock(id uint, quantity int) error {
	if tt, ok := m.types[id]; ok {
		tt.Stock -= quantity
		return nil
	}
	return fmt.Errorf("ticket type not found")
}

func (m *mockTicketTypeRepo) AddStock(id uint, quantity int) error {
	if tt, ok := m.types[id]; ok {
		tt.Stock += quantity
		return nil
	}
	return fmt.Errorf("ticket type not found")
}

func (m *mockTicketTypeRepo) AtomicDeductStock(id uint, quantity int) error {
	if tt, ok := m.types[id]; ok {
		if tt.Stock < quantity {
			return fmt.Errorf("库存不足")
		}
		tt.Stock -= quantity
		return nil
	}
	return fmt.Errorf("ticket type not found")
}

var _ repository.TicketRepository = (*mockTicketRepo)(nil)
var _ repository.TicketTypeRepository = (*mockTicketTypeRepo)(nil)

func TestTicketService_PayTicket_OptimisticLock(t *testing.T) {
	ticketRepo := newMockTicketRepo()
	ticketTypeRepo := newMockTicketTypeRepo()

	ticket := &db.Ticket{
		UserID:       1,
		EventID:      10,
		TicketTypeID: 100,
		OrderNo:      "TK1234567890",
		Quantity:     2,
		Status:       constants.TicketStatusReserved,
	}
	_ = ticketRepo.Create(ticket)

	svc := NewTicketService(nil, nil, nil, ticketRepo, ticketTypeRepo, nil)

	// 正常支付：状态从 reserved 转换到 paid
	err := svc.PayTicket(1, ticket.ID)
	if err != nil {
		t.Fatalf("PayTicket failed: %v", err)
	}

	updatedTicket, _ := ticketRepo.FindByID(ticket.ID)
	if updatedTicket.Status != constants.TicketStatusPaid {
		t.Fatalf("expected status %s, got %s", constants.TicketStatusPaid, updatedTicket.Status)
	}

	// 重复支付应失败（状态已为 paid，不再允许重复支付）
	err = svc.PayTicket(1, ticket.ID)
	if err == nil {
		t.Fatal("expected error on duplicate payment, got nil")
	}
}

func TestTicketService_GetTicketByOrderNo(t *testing.T) {
	ticketRepo := newMockTicketRepo()
	ticketTypeRepo := newMockTicketTypeRepo()

	tt := &db.TicketType{
		Name:  "VIP票",
		Price: 888.0,
	}
	tt.ID = 100
	_ = ticketTypeRepo.Create(tt)

	ticket := &db.Ticket{
		UserID:       1,
		EventID:      10,
		TicketTypeID: 100,
		OrderNo:      "TK88888888",
		Quantity:     1,
		TotalPrice:   888.0,
		Status:       constants.TicketStatusReserved,
	}
	_ = ticketRepo.Create(ticket)

	svc := NewTicketService(nil, nil, nil, ticketRepo, ticketTypeRepo, nil)

	// 正确查询
	out, err := svc.GetTicketByOrderNo(1, "TK88888888")
	if err != nil {
		t.Fatalf("GetTicketByOrderNo failed: %v", err)
	}
	if out.OrderNo != "TK88888888" || out.TicketName != "VIP票" {
		t.Fatalf("unexpected ticket output: %+v", out)
	}

	// 越权查询其他用户的订单
	_, err = svc.GetTicketByOrderNo(2, "TK88888888")
	if err == nil {
		t.Fatal("expected access denied error, got nil")
	}

	// 不存在的订单
	_, err = svc.GetTicketByOrderNo(1, "TK_NOT_EXIST")
	if err == nil {
		t.Fatal("expected error for nonexistent order, got nil")
	}
}

func TestTicketService_UseTicket(t *testing.T) {
	ticketRepo := newMockTicketRepo()
	ticketTypeRepo := newMockTicketTypeRepo()

	ticket := &db.Ticket{
		UserID:       1,
		EventID:      10,
		TicketTypeID: 100,
		OrderNo:      "TKUSE123",
		Quantity:     1,
		Status:       constants.TicketStatusPaid,
	}
	_ = ticketRepo.Create(ticket)

	svc := NewTicketService(nil, nil, nil, ticketRepo, ticketTypeRepo, nil)

	// 正常核销
	err := svc.UseTicket(1, ticket.ID)
	if err != nil {
		t.Fatalf("UseTicket failed: %v", err)
	}

	updated, _ := ticketRepo.FindByID(ticket.ID)
	if updated.Status != constants.TicketStatusUsed {
		t.Fatalf("expected status %s, got %s", constants.TicketStatusUsed, updated.Status)
	}

	// 未支付的票不能核销
	unpaidTicket := &db.Ticket{
		UserID:       1,
		EventID:      10,
		TicketTypeID: 100,
		OrderNo:      "TKUNPAID",
		Quantity:     1,
		Status:       constants.TicketStatusReserved,
	}
	_ = ticketRepo.Create(unpaidTicket)

	err = svc.UseTicket(1, unpaidTicket.ID)
	if err == nil {
		t.Fatal("expected error for unconfirmed ticket use, got nil")
	}
}

func TestExpireTicket_AddStock_Optimistic(t *testing.T) {
	ticketRepo := newMockTicketRepo()
	ticketTypeRepo := newMockTicketTypeRepo()

	tt := &db.TicketType{
		Name:  "普通票",
		Stock: 50,
	}
	tt.ID = 101
	_ = ticketTypeRepo.Create(tt)

	ticket := &db.Ticket{
		UserID:       1,
		EventID:      10,
		TicketTypeID: 101,
		Quantity:     2,
		Status:       constants.TicketStatusReserved,
		OrderNo:      "TKEXPIRE01",
	}
	_ = ticketRepo.Create(ticket)

	// 模拟过期处理（由于不涉及真实的 Redis，传入 nil redis）
	err := expireTicket(context.Background(), ticket, ticketRepo, ticketTypeRepo, nil)
	if err != nil {
		t.Fatalf("expireTicket failed: %v", err)
	}

	// 验证票据状态已为 expired
	updatedTicket, _ := ticketRepo.FindByID(ticket.ID)
	if updatedTicket.Status != constants.TicketStatusExpired {
		t.Fatalf("expected status %s, got %s", constants.TicketStatusExpired, updatedTicket.Status)
	}

	// 验证库存已加回（50 + 2 = 52）
	updatedType, _ := ticketTypeRepo.FindByID(101)
	if updatedType.Stock != 52 {
		t.Fatalf("expected stock 52, got %d (AddStock bug check)", updatedType.Stock)
	}

	// 再次尝试过期已过期的票（乐观锁应阻止重复返还库存）
	err = expireTicket(context.Background(), updatedTicket, ticketRepo, ticketTypeRepo, nil)
	if err != nil {
		t.Fatalf("second expireTicket should succeed silently, got error: %v", err)
	}
	// 库存不应再次增加
	updatedType2, _ := ticketTypeRepo.FindByID(101)
	if updatedType2.Stock != 52 {
		t.Fatalf("stock was modified again! expected 52, got %d", updatedType2.Stock)
	}
}

func TestTicketService_FastDropAndPrewarm(t *testing.T) {
	ticketRepo := newMockTicketRepo()
	ticketTypeRepo := newMockTicketTypeRepo()
	eventRepo := newMockEventRepoForTest()

	// 创建活动与票种
	evt := &db.Event{
		Title:  "Seckill Fest",
		Status: constants.EventStatusOnSale,
	}
	_ = eventRepo.Create(evt)

	tt := &db.TicketType{
		EventID:    evt.ID,
		Name:       "VIP",
		Price:      888,
		Stock:      10,
		MaxPerUser: 1,
	}
	_ = ticketTypeRepo.Create(tt)

	svc := NewTicketService(nil, nil, nil, ticketRepo, ticketTypeRepo, eventRepo)

	// 1. 验证 PrewarmEvent 成功加载元数据
	if err := svc.PrewarmEvent(evt.ID); err != nil {
		t.Fatalf("PrewarmEvent failed: %v", err)
	}

	// 验证内存中已缓存元数据，且无需再查 DB
	eventMeta, err := svc.getEventMeta(evt.ID)
	if err != nil || eventMeta.Status != constants.EventStatusOnSale {
		t.Fatalf("getEventMeta failed or wrong status: %v", err)
	}

	ttMeta, err := svc.getTicketTypeMeta(tt.ID)
	if err != nil || ttMeta.MaxPerUser != 1 {
		t.Fatalf("getTicketTypeMeta failed or wrong max: %v", err)
	}

	// 2. 测试滑动 TTL 售罄熔断标记 (Fast Drop)
	stockKey := fmt.Sprintf("ticket:%d:%d", evt.ID, tt.ID)
	svc.soldOutMap.Store(stockKey, time.Now().Add(100*time.Millisecond))

	// 在 100ms 窗口内，任何秒杀请求必须被内存纳秒级拦截
	_, err = svc.PurchaseTicket(context.Background(), &PurchaseTicketInput{
		UserID:       1,
		EventID:      evt.ID,
		TicketTypeID: tt.ID,
		Quantity:     1,
	})
	if err != ErrTicketSoldOut {
		t.Fatalf("expected ErrTicketSoldOut from local Fast Drop, got: %v", err)
	}

	// 等待 120ms，熔断标记自动过期自愈（允许订单超时取消库存回滚后重新探活）
	time.Sleep(120 * time.Millisecond)

	val, ok := svc.soldOutMap.Load(stockKey)
	if !ok || !time.Now().After(val.(time.Time)) {
		t.Fatalf("expected soldOutUntil to be in the past after sleep")
	}

	// 3. 再次执行 PrewarmEvent，验证自动清理熔断标记
	svc.soldOutMap.Store(stockKey, time.Now().Add(time.Hour))
	_ = svc.PrewarmEvent(evt.ID)
	if _, ok := svc.soldOutMap.Load(stockKey); ok {
		t.Fatalf("expected soldOutMap key to be deleted after PrewarmEvent")
	}
}

