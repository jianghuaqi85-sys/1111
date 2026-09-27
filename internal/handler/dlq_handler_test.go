package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"order-system/internal/pkg/db"
)

type mockDLQRepoForHandlerTest struct {
	records map[uint]*db.DLQRecord
	lastID  uint
}

func newMockDLQRepoForHandlerTest() *mockDLQRepoForHandlerTest {
	return &mockDLQRepoForHandlerTest{records: make(map[uint]*db.DLQRecord)}
}

func (m *mockDLQRepoForHandlerTest) Create(record *db.DLQRecord) error {
	m.lastID++
	record.ID = m.lastID
	m.records[record.ID] = record
	return nil
}

func (m *mockDLQRepoForHandlerTest) FindByID(id uint) (*db.DLQRecord, error) {
	if r, ok := m.records[id]; ok {
		return r, nil
	}
	return nil, nil
}

func (m *mockDLQRepoForHandlerTest) FindByOrderNo(orderNo string) (*db.DLQRecord, error) {
	for _, r := range m.records {
		if r.OrderNo == orderNo {
			return r, nil
		}
	}
	return nil, nil
}

func (m *mockDLQRepoForHandlerTest) FindAll(page, limit int, status string) ([]db.DLQRecord, int64, error) {
	var list []db.DLQRecord
	for _, r := range m.records {
		if status == "" || r.Status == status {
			list = append(list, *r)
		}
	}
	return list, int64(len(list)), nil
}

func (m *mockDLQRepoForHandlerTest) UpdateStatus(id uint, status string, errorMsg string) error {
	if r, ok := m.records[id]; ok {
		r.Status = status
		r.ErrorMessage = errorMsg
	}
	return nil
}

func (m *mockDLQRepoForHandlerTest) MarkCompensated(id uint, status string) error {
	if r, ok := m.records[id]; ok {
		r.Status = status
		now := time.Now()
		r.CompensatedAt = &now
	}
	return nil
}

func TestDLQHandler_ListAndReplay(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := newMockDLQRepoForHandlerTest()

	_ = repo.Create(&db.DLQRecord{
		Topic:        "ticket.orders.dlq",
		OrderNo:      "TK2026_TEST_01",
		UserID:       1,
		EventID:      10,
		TicketTypeID: 100,
		Quantity:     2,
		Status:       "compensated",
	})

	_ = repo.Create(&db.DLQRecord{
		Topic:        "ticket.orders.dlq",
		OrderNo:      "TK2026_TEST_02",
		UserID:       2,
		EventID:      10,
		TicketTypeID: 100,
		Quantity:     1,
		Status:       "pending",
	})

	h := NewDLQHandler(repo)
	r := gin.New()
	r.GET("/admin/dlq", h.ListDLQRecords)
	r.GET("/admin/dlq/:id", h.GetDLQRecord)
	r.POST("/admin/dlq/:id/replay", h.ReplayRecord)

	// 1. 测试列表查询
	req1 := httptest.NewRequest("GET", "/admin/dlq?page=1&limit=10", nil)
	rec1 := httptest.NewRecorder()
	r.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec1.Code)
	}

	var listResp struct {
		Data []db.DLQRecord `json:"data"`
		Meta struct {
			Total int64 `json:"total"`
		} `json:"meta"`
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("failed to decode list response: %v", err)
	}
	if listResp.Meta.Total != 2 {
		t.Fatalf("expected total 2, got %d", listResp.Meta.Total)
	}

	// 2. 测试获取单个详情
	req2 := httptest.NewRequest("GET", "/admin/dlq/1", nil)
	rec2 := httptest.NewRecorder()
	r.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected status 200 for detail, got %d", rec2.Code)
	}

	// 3. 测试手动 Replay 操作
	body := strings.NewReader(`{"action":"retry"}`)
	req3 := httptest.NewRequest("POST", "/admin/dlq/2/replay", body)
	req3.Header.Set("Content-Type", "application/json")
	rec3 := httptest.NewRecorder()
	r.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected status 200 for replay, got %d", rec3.Code)
	}

	rec, _ := repo.FindByID(2)
	if rec.Status != "replayed" {
		t.Fatalf("expected record 2 status 'replayed', got '%s'", rec.Status)
	}
}
