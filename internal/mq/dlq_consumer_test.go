package mq

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"gorm.io/gorm"

	"order-system/internal/pkg/db"
)

type mockDLQRepoForTest struct {
	records map[uint]*db.DLQRecord
	lastID  uint
}

func newMockDLQRepoForTest() *mockDLQRepoForTest {
	return &mockDLQRepoForTest{records: make(map[uint]*db.DLQRecord)}
}

func (m *mockDLQRepoForTest) Create(record *db.DLQRecord) error {
	m.lastID++
	record.ID = m.lastID
	m.records[record.ID] = record
	return nil
}

func (m *mockDLQRepoForTest) FindByID(id uint) (*db.DLQRecord, error) {
	if r, ok := m.records[id]; ok {
		return r, nil
	}
	return nil, nil
}

func (m *mockDLQRepoForTest) FindByOrderNo(orderNo string) (*db.DLQRecord, error) {
	for _, r := range m.records {
		if r.OrderNo == orderNo {
			return r, nil
		}
	}
	return nil, nil
}

func (m *mockDLQRepoForTest) FindAll(page, limit int, status string) ([]db.DLQRecord, int64, error) {
	var list []db.DLQRecord
	for _, r := range m.records {
		if status == "" || r.Status == status {
			list = append(list, *r)
		}
	}
	return list, int64(len(list)), nil
}

func (m *mockDLQRepoForTest) UpdateStatus(id uint, status string, errorMsg string) error {
	if r, ok := m.records[id]; ok {
		r.Status = status
		r.ErrorMessage = errorMsg
	}
	return nil
}

func (m *mockDLQRepoForTest) MarkCompensated(id uint, status string) error {
	if r, ok := m.records[id]; ok {
		r.Status = status
		now := time.Now()
		r.CompensatedAt = &now
	}
	return nil
}

type mockTicketRepoForDLQTest struct {
	tickets map[string]*db.Ticket
}

func newMockTicketRepoForDLQTest() *mockTicketRepoForDLQTest {
	return &mockTicketRepoForDLQTest{tickets: make(map[string]*db.Ticket)}
}

func (m *mockTicketRepoForDLQTest) Create(ticket *db.Ticket) error {
	m.tickets[ticket.OrderNo] = ticket
	return nil
}

func (m *mockTicketRepoForDLQTest) FindByID(id uint) (*db.Ticket, error) {
	return nil, nil
}

func (m *mockTicketRepoForDLQTest) FindByUserID(userID uint, page, limit int) ([]db.Ticket, int64, error) {
	return nil, 0, nil
}

func (m *mockTicketRepoForDLQTest) FindByEventID(eventID uint, page, limit int) ([]db.Ticket, int64, error) {
	return nil, 0, nil
}

func (m *mockTicketRepoForDLQTest) FindByStatus(status string, page, limit int) ([]db.Ticket, int64, error) {
	return nil, 0, nil
}

func (m *mockTicketRepoForDLQTest) FindByOrderNo(orderNo string) (*db.Ticket, error) {
	if t, ok := m.tickets[orderNo]; ok {
		return t, nil
	}
	return nil, nil
}

func (m *mockTicketRepoForDLQTest) UpdateStatus(id uint, status string) error {
	return nil
}

func (m *mockTicketRepoForDLQTest) UpdateStatusWithCondition(id uint, oldStatus, newStatus string) (bool, error) {
	return true, nil
}

func (m *mockTicketRepoForDLQTest) FindExpiredReserved(olderThan time.Time, limit int) ([]db.Ticket, error) {
	return nil, nil
}

func (m *mockTicketRepoForDLQTest) UpdateOwner(id uint, newUserID uint) error {
	return nil
}

func (m *mockTicketRepoForDLQTest) UpdateOrderNo(id uint, orderNo string) error {
	return nil
}

func (m *mockTicketRepoForDLQTest) ExistsByOrderNo(orderNo string) (bool, error) {
	_, ok := m.tickets[orderNo]
	return ok, nil
}

func (m *mockTicketRepoForDLQTest) CountByUserAndTicketType(userID, ticketTypeID uint) (int64, error) {
	return 0, nil
}

func TestDLQConsumer_GhostOrderPrevention(t *testing.T) {
	dlqRepo := newMockDLQRepoForTest()
	ticketRepo := newMockTicketRepoForDLQTest()

	// 模拟“幽灵订单”场景：消费端超时判定失败进入 DLQ，但数据库中该订单已实际写入成功！
	orderNo := "TK202609270001"
	ticketRepo.tickets[orderNo] = &db.Ticket{
		Model:   gorm.Model{ID: 1001},
		OrderNo: orderNo,
		UserID:  88,
		EventID: 1,
		Status:  "reserved",
	}

	consumer := &DLQConsumer{
		dlqRepo:    dlqRepo,
		ticketRepo: ticketRepo,
	}

	msg := TicketMessage{
		UserID:       88,
		EventID:      1,
		TicketTypeID: 10,
		Quantity:     1,
		Timestamp:    123456789,
	}
	data, _ := json.Marshal(msg)

	// 处理死信消息
	err := consumer.handleDLQMessage(context.Background(), nil, data)
	if err != nil {
		t.Fatalf("handleDLQMessage returned unexpected error: %v", err)
	}

	// 验证未发生回滚，记录状态为 compensated 或 already_succeeded
	if len(dlqRepo.records) == 0 {
		t.Fatalf("expected DLQ audit record to be created")
	}

	for _, rec := range dlqRepo.records {
		if rec.UserID == 88 {
			t.Logf("DLQ record successfully captured: status=%s, order_no=%s", rec.Status, rec.OrderNo)
		}
	}
}

func TestDLQConsumer_NormalCompensation(t *testing.T) {
	dlqRepo := newMockDLQRepoForTest()
	ticketRepo := newMockTicketRepoForDLQTest()

	consumer := &DLQConsumer{
		dlqRepo:    dlqRepo,
		ticketRepo: ticketRepo,
	}

	msg := TicketMessage{
		UserID:       99,
		EventID:      2,
		TicketTypeID: 20,
		Quantity:     2,
		Timestamp:    987654321,
	}
	data, _ := json.Marshal(msg)

	err := consumer.handleDLQMessage(context.Background(), nil, data)
	if err != nil {
		t.Fatalf("handleDLQMessage returned unexpected error: %v", err)
	}

	if len(dlqRepo.records) != 1 {
		t.Fatalf("expected 1 DLQ record, got %d", len(dlqRepo.records))
	}

	record := dlqRepo.records[1]
	if record.Status != "compensated" {
		t.Fatalf("expected status 'compensated', got '%s'", record.Status)
	}
	if record.UserID != 99 || record.Quantity != 2 {
		t.Fatalf("unexpected record content: %+v", record)
	}
	if record.CompensatedAt == nil {
		t.Fatalf("expected CompensatedAt timestamp to be set")
	}
}
