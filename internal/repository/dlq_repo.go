package repository

import (
	"time"

	"gorm.io/gorm"

	"order-system/internal/pkg/db"
)

type DLQRepository interface {
	Create(record *db.DLQRecord) error
	FindByID(id uint) (*db.DLQRecord, error)
	FindByOrderNo(orderNo string) (*db.DLQRecord, error)
	FindAll(page, limit int, status string) ([]db.DLQRecord, int64, error)
	UpdateStatus(id uint, status string, errorMsg string) error
	MarkCompensated(id uint, status string) error
}

type dlqRepository struct {
	db *gorm.DB
}

func NewDLQRepository(database *gorm.DB) DLQRepository {
	return &dlqRepository{db: database}
}

func (r *dlqRepository) Create(record *db.DLQRecord) error {
	return r.db.Create(record).Error
}

func (r *dlqRepository) FindByID(id uint) (*db.DLQRecord, error) {
	var record db.DLQRecord
	err := r.db.First(&record, id).Error
	if err != nil {
		return nil, err
	}
	return &record, nil
}

func (r *dlqRepository) FindByOrderNo(orderNo string) (*db.DLQRecord, error) {
	var record db.DLQRecord
	err := r.db.Where("order_no = ?", orderNo).First(&record).Error
	if err != nil {
		return nil, err
	}
	return &record, nil
}

func (r *dlqRepository) FindAll(page, limit int, status string) ([]db.DLQRecord, int64, error) {
	var records []db.DLQRecord
	var total int64

	query := r.db.Model(&db.DLQRecord{})
	if status != "" {
		query = query.Where("status = ?", status)
	}

	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	offset := (page - 1) * limit
	err := query.Order("id DESC").Offset(offset).Limit(limit).Find(&records).Error
	return records, total, err
}

func (r *dlqRepository) UpdateStatus(id uint, status string, errorMsg string) error {
	updates := map[string]interface{}{
		"status": status,
	}
	if errorMsg != "" {
		updates["error_message"] = errorMsg
	}
	return r.db.Model(&db.DLQRecord{}).Where("id = ?", id).Updates(updates).Error
}

func (r *dlqRepository) MarkCompensated(id uint, status string) error {
	now := time.Now()
	return r.db.Model(&db.DLQRecord{}).Where("id = ?", id).Updates(map[string]interface{}{
		"status":         status,
		"compensated_at": &now,
	}).Error
}
