package service

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"order-system/internal/pkg/db"
)

type mockEventRepoForTest struct {
	events      map[uint]*db.Event
	findCounter int64
	mu          sync.Mutex
}

func newMockEventRepoForTest() *mockEventRepoForTest {
	return &mockEventRepoForTest{
		events: make(map[uint]*db.Event),
	}
}

func (m *mockEventRepoForTest) Create(event *db.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	event.ID = uint(len(m.events) + 1)
	m.events[event.ID] = event
	return nil
}

func (m *mockEventRepoForTest) FindByID(id uint) (*db.Event, error) {
	atomic.AddInt64(&m.findCounter, 1)
	// 模拟数据库微小耗时，以测试并发 SingleFlight 聚合效果
	time.Sleep(20 * time.Millisecond)

	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.events[id]; ok {
		return e, nil
	}
	return nil, nil
}

func (m *mockEventRepoForTest) FindAll(page, limit int) ([]db.Event, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var res []db.Event
	for _, e := range m.events {
		res = append(res, *e)
	}
	return res, int64(len(res)), nil
}

func (m *mockEventRepoForTest) FindByStatus(status string, page, limit int) ([]db.Event, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var res []db.Event
	for _, e := range m.events {
		if e.Status == status {
			res = append(res, *e)
		}
	}
	return res, int64(len(res)), nil
}

func (m *mockEventRepoForTest) Update(event *db.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events[event.ID] = event
	return nil
}

func (m *mockEventRepoForTest) UpdateStatus(id uint, status string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.events[id]; ok {
		e.Status = status
	}
	return nil
}

func (m *mockEventRepoForTest) UpdateTotalStock(id uint, totalStock int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.events[id]; ok {
		e.TotalStock = totalStock
	}
	return nil
}

func (m *mockEventRepoForTest) Delete(id uint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.events, id)
	return nil
}

type mockTicketTypeRepoForTest struct {
	types map[uint]*db.TicketType
	mu    sync.Mutex
}

func newMockTicketTypeRepoForTest() *mockTicketTypeRepoForTest {
	return &mockTicketTypeRepoForTest{
		types: make(map[uint]*db.TicketType),
	}
}

func (m *mockTicketTypeRepoForTest) Create(tt *db.TicketType) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	tt.ID = uint(len(m.types) + 1)
	m.types[tt.ID] = tt
	return nil
}

func (m *mockTicketTypeRepoForTest) FindByID(id uint) (*db.TicketType, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.types[id]; ok {
		return t, nil
	}
	return nil, nil
}

func (m *mockTicketTypeRepoForTest) FindByIDs(ids []uint) ([]db.TicketType, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var res []db.TicketType
	for _, id := range ids {
		if t, ok := m.types[id]; ok {
			res = append(res, *t)
		}
	}
	return res, nil
}

func (m *mockTicketTypeRepoForTest) FindByEventID(eventID uint) ([]db.TicketType, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var res []db.TicketType
	for _, t := range m.types {
		if t.EventID == eventID {
			res = append(res, *t)
		}
	}
	return res, nil
}

func (m *mockTicketTypeRepoForTest) Update(tt *db.TicketType) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.types[tt.ID] = tt
	return nil
}

func (m *mockTicketTypeRepoForTest) Delete(id uint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.types, id)
	return nil
}

func (m *mockTicketTypeRepoForTest) UpdateStock(id uint, quantity int) error {
	return nil
}

func (m *mockTicketTypeRepoForTest) DeductStock(id uint) error {
	return nil
}

func (m *mockTicketTypeRepoForTest) AtomicDeductStock(id uint, quantity int) error {
	return nil
}

func (m *mockTicketTypeRepoForTest) AddStock(id uint, quantity int) error {
	return nil
}

func TestEventService_SingleFlightCoalescing(t *testing.T) {
	eventRepo := newMockEventRepoForTest()
	ticketTypeRepo := newMockTicketTypeRepoForTest()

	svc := NewEventService(eventRepo, ticketTypeRepo, nil)

	// 创建一个测试活动
	evt, err := svc.CreateEvent(CreateEventInput{
		Title:       "Concert 2026",
		Description: "SingleFlight Stress Test",
		Location:    "Beijing National Stadium",
		StartTime:   time.Now().Add(time.Hour),
		EndTime:     time.Now().Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("failed to create event: %v", err)
	}

	_, err = svc.CreateTicketType(evt.ID, CreateTicketTypeInput{
		Name:       "VIP",
		Price:      999,
		Stock:      100,
		MaxPerUser: 2,
	})
	if err != nil {
		t.Fatalf("failed to create ticket type: %v", err)
	}

	// 重置查询计数器
	atomic.StoreInt64(&eventRepo.findCounter, 0)

	// 并发启动 50 个 goroutine 同时获取同一个活动的详情
	concurrency := 50
	var wg sync.WaitGroup
	errCh := make(chan error, concurrency)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := svc.GetEvent(evt.ID)
			if err != nil {
				errCh <- err
				return
			}
			if out == nil || out.Title != "Concert 2026" {
				errCh <- fmt.Errorf("unexpected event output: %v", out)
				return
			}
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("goroutine failed: %v", err)
	}

	callCount := atomic.LoadInt64(&eventRepo.findCounter)
	// 50 个高并发请求经过 SingleFlight 聚合后，DB 实际调用次数必须远小于 50（通常聚合为 1~2 次）
	if callCount > 5 {
		t.Fatalf("SingleFlight failed to coalesce requests, db called %d times for %d concurrent requests",
			callCount, concurrency)
	}
	t.Logf("SingleFlight coalesced %d concurrent requests into %d DB queries", concurrency, callCount)
}

func TestEventService_StockSingleFlight(t *testing.T) {
	eventRepo := newMockEventRepoForTest()
	ticketTypeRepo := newMockTicketTypeRepoForTest()

	svc := NewEventService(eventRepo, ticketTypeRepo, nil)

	evt, err := svc.CreateEvent(CreateEventInput{
		Title:     "Stock Test Event",
		Location:  "Online",
		StartTime: time.Now().Add(time.Hour),
		EndTime:   time.Now().Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("failed to create event: %v", err)
	}

	_, _ = svc.CreateTicketType(evt.ID, CreateTicketTypeInput{
		Name:  "Standard",
		Price: 100,
		Stock: 50,
	})

	atomic.StoreInt64(&eventRepo.findCounter, 0)

	var wg sync.WaitGroup
	concurrency := 30
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stock, err := svc.GetEventStock(evt.ID)
			if err != nil || len(stock) == 0 {
				t.Errorf("failed to get stock: %v", err)
			}
		}()
	}
	wg.Wait()

	calls := atomic.LoadInt64(&eventRepo.findCounter)
	if calls > 5 {
		t.Fatalf("SingleFlight failed on stock check, db called %d times for %d requests", calls, concurrency)
	}
	t.Logf("Stock SingleFlight coalesced %d requests into %d DB queries", concurrency, calls)
}

func TestEventService_GetEventNotFound(t *testing.T) {
	eventRepo := newMockEventRepoForTest()
	ticketTypeRepo := newMockTicketTypeRepoForTest()
	svc := NewEventService(eventRepo, ticketTypeRepo, nil)

	_, err := svc.GetEvent(999999)
	if err == nil {
		t.Fatalf("expected error for non-existent event, got nil")
	}
}

func TestEventService_LifecycleTransitions(t *testing.T) {
	eventRepo := newMockEventRepoForTest()
	ticketTypeRepo := newMockTicketTypeRepoForTest()
	svc := NewEventService(eventRepo, ticketTypeRepo, nil)

	evt, _ := svc.CreateEvent(CreateEventInput{
		Title:     "Lifecycle Event",
		Location:  "Shanghai",
		StartTime: time.Now().Add(time.Hour),
		EndTime:   time.Now().Add(2 * time.Hour),
	})
	_, _ = svc.CreateTicketType(evt.ID, CreateTicketTypeInput{
		Name:  "Seat A",
		Price: 200,
		Stock: 10,
	})

	// 发布活动
	if err := svc.PublishEvent(evt.ID); err != nil {
		t.Fatalf("failed to publish: %v", err)
	}

	// 下架活动
	if err := svc.UnpublishEvent(evt.ID); err != nil {
		t.Fatalf("failed to unpublish: %v", err)
	}

	// 结束活动
	if err := svc.EndEvent(evt.ID); err != nil {
		t.Fatalf("failed to end event: %v", err)
	}
}
