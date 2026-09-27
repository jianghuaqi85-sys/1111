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

type TicketTransferService struct {
	db           *gorm.DB
	redis        *pkgredis.RedisClientWrapper
	ticketRepo   repository.TicketRepository
	transferRepo repository.TicketTransferRepository
	userRepo     repository.UserRepository
}

func NewTicketTransferService(
	ticketRepo repository.TicketRepository,
	transferRepo repository.TicketTransferRepository,
	userRepo repository.UserRepository,
) *TicketTransferService {
	return &TicketTransferService{
		ticketRepo:   ticketRepo,
		transferRepo: transferRepo,
		userRepo:     userRepo,
	}
}

func (s *TicketTransferService) SetDB(database *gorm.DB) *TicketTransferService {
	s.db = database
	return s
}

func (s *TicketTransferService) SetRedis(redis *pkgredis.RedisClientWrapper) *TicketTransferService {
	s.redis = redis
	return s
}

type RequestTransferInput struct {
	TicketID uint
	ToUserID uint
	Reason   string
}

func (s *TicketTransferService) RequestTransfer(userID uint, input RequestTransferInput) (*db.TicketTransfer, error) {
	if input.ToUserID == userID {
		return nil, fmt.Errorf("不能转让给自己")
	}

	// 1. 分布式锁保护票据操作，防止并发重复提交转让申请
	if s.redis != nil {
		lock := s.redis.NewLock(fmt.Sprintf("lock:ticket:%d", input.TicketID), 5*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		ok, err := lock.TryLock(ctx)
		if err != nil || !ok {
			return nil, fmt.Errorf("票务正在处理中，请稍后重试")
		}
		defer func() {
			unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer unlockCancel()
			_ = lock.Unlock(unlockCtx)
		}()
	}

	// 检查票务是否存在
	ticket, err := s.ticketRepo.FindByID(input.TicketID)
	if err != nil || ticket == nil {
		return nil, fmt.Errorf("票务不存在")
	}

	// 检查是否是票务所有者
	if ticket.UserID != userID {
		return nil, fmt.Errorf("无权转让此票务")
	}

	// 检查票务状态是否可以转让
	if ticket.Status != "paid" {
		return nil, fmt.Errorf("只有已支付的票务才能转让")
	}

	// 检查是否已有待审核的转让请求
	existing, _ := s.transferRepo.FindByTicketID(input.TicketID)
	if existing != nil {
		return nil, fmt.Errorf("已有待审核的转让请求")
	}

	// 检查目标用户是否存在
	toUser, err := s.userRepo.FindByID(input.ToUserID)
	if err != nil || toUser == nil {
		return nil, fmt.Errorf("目标用户不存在")
	}

	// 创建转让请求
	transfer := &db.TicketTransfer{
		TicketID:   input.TicketID,
		FromUserID: userID,
		ToUserID:   input.ToUserID,
		Status:     "pending",
		Reason:     input.Reason,
	}

	if err := s.transferRepo.Create(transfer); err != nil {
		return nil, fmt.Errorf("创建转让请求失败: %w", err)
	}

	return transfer, nil
}

func (s *TicketTransferService) ApproveTransfer(transferID, adminID uint) error {
	transfer, err := s.transferRepo.FindByID(transferID)
	if err != nil || transfer == nil {
		return fmt.Errorf("转让请求不存在")
	}

	if transfer.Status != "pending" {
		return fmt.Errorf("该转让请求已处理")
	}

	// 分布式锁保护票务状态流转
	if s.redis != nil {
		lock := s.redis.NewLock(fmt.Sprintf("lock:ticket:%d", transfer.TicketID), 5*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := lock.LockWithRetry(ctx, 3, 200*time.Millisecond); err != nil {
			return fmt.Errorf("票务正在处理中，请稍后重试")
		}
		defer func() {
			unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer unlockCancel()
			_ = lock.Unlock(unlockCtx)
		}()
	}

	if s.db != nil {
		return s.db.Transaction(func(tx *gorm.DB) error {
			var curTransfer db.TicketTransfer
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&curTransfer, transferID).Error; err != nil {
				return fmt.Errorf("转让请求不存在")
			}
			if curTransfer.Status != "pending" {
				return fmt.Errorf("该转让请求已处理")
			}

			var ticket db.Ticket
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&ticket, curTransfer.TicketID).Error; err != nil {
				return fmt.Errorf("票务不存在")
			}
			if ticket.UserID != curTransfer.FromUserID {
				return fmt.Errorf("票务当前持有者已变更，无法完成转让")
			}
			if ticket.Status != "paid" {
				return fmt.Errorf("票务非已支付状态，无法转让")
			}

			now := time.Now()
			resTransfer := tx.Model(&db.TicketTransfer{}).
				Where("id = ? AND status = ?", transferID, "pending").
				Updates(map[string]interface{}{
					"status":      "approved",
					"reviewed_by": adminID,
					"reviewed_at": &now,
				})
			if resTransfer.Error != nil || resTransfer.RowsAffected == 0 {
				return fmt.Errorf("更新转让记录失败或已被并发处理")
			}

			resTicket := tx.Model(&db.Ticket{}).
				Where("id = ? AND user_id = ?", ticket.ID, curTransfer.FromUserID).
				Updates(map[string]interface{}{
					"user_id":         curTransfer.ToUserID,
					"transfer_status": "approved",
					"transferred_to":  curTransfer.ToUserID,
				})
			if resTicket.Error != nil || resTicket.RowsAffected == 0 {
				return fmt.Errorf("更新票务所属人失败或已被并发篡改")
			}

			return nil
		})
	}

	// 降级无 DB 实例路径（如纯单元测试环境）
	now := time.Now()
	transfer.Status = "approved"
	transfer.ReviewedBy = adminID
	transfer.ReviewedAt = &now

	if err := s.transferRepo.Update(transfer); err != nil {
		return fmt.Errorf("更新转让状态失败: %w", err)
	}

	ticket, err := s.ticketRepo.FindByID(transfer.TicketID)
	if err != nil || ticket == nil {
		return fmt.Errorf("票务不存在")
	}

	if err := s.ticketRepo.UpdateOwner(ticket.ID, transfer.ToUserID); err != nil {
		return fmt.Errorf("更新票务失败: %w", err)
	}

	return nil
}

func (s *TicketTransferService) RejectTransfer(transferID, adminID uint, reason string) error {
	if s.db != nil {
		now := time.Now()
		res := s.db.Model(&db.TicketTransfer{}).
			Where("id = ? AND status = ?", transferID, "pending").
			Updates(map[string]interface{}{
				"status":      "rejected",
				"reviewed_by": adminID,
				"reviewed_at": &now,
				"reason":      reason,
			})
		if res.Error != nil {
			return fmt.Errorf("更新转让状态失败: %w", res.Error)
		}
		if res.RowsAffected == 0 {
			return fmt.Errorf("转让请求不存在或已被处理")
		}
		return nil
	}

	transfer, err := s.transferRepo.FindByID(transferID)
	if err != nil || transfer == nil {
		return fmt.Errorf("转让请求不存在")
	}

	if transfer.Status != "pending" {
		return fmt.Errorf("该转让请求已处理")
	}

	// 更新转让状态
	now := time.Now()
	transfer.Status = "rejected"
	transfer.ReviewedBy = adminID
	transfer.ReviewedAt = &now
	transfer.Reason = reason

	if err := s.transferRepo.Update(transfer); err != nil {
		return fmt.Errorf("更新转让状态失败: %w", err)
	}

	return nil
}

func (s *TicketTransferService) GetPendingTransfers() ([]db.TicketTransfer, error) {
	return s.transferRepo.FindPending()
}

func (s *TicketTransferService) GetTransferHistory(userID uint) ([]db.TicketTransfer, error) {
	return s.transferRepo.FindByUserID(userID)
}

func (s *TicketTransferService) DirectGift(userID uint, input RequestTransferInput) (*db.TicketTransfer, error) {
	if input.ToUserID == userID {
		return nil, fmt.Errorf("不能转让给自己")
	}

	if s.redis != nil {
		lock := s.redis.NewLock(fmt.Sprintf("lock:ticket:%d", input.TicketID), 5*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		ok, err := lock.TryLock(ctx)
		if err != nil || !ok {
			return nil, fmt.Errorf("票务正在处理中，请稍后重试")
		}
		defer func() {
			unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer unlockCancel()
			_ = lock.Unlock(unlockCtx)
		}()
	}

	if s.db != nil {
		var transfer *db.TicketTransfer
		err := s.db.Transaction(func(tx *gorm.DB) error {
			var ticket db.Ticket
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&ticket, input.TicketID).Error; err != nil {
				return fmt.Errorf("票务不存在")
			}

			if ticket.UserID != userID {
				return fmt.Errorf("无权转让此票务")
			}

			if ticket.Status != "paid" {
				return fmt.Errorf("只有已支付的票务才能转让")
			}

			var toUser db.User
			if err := tx.First(&toUser, input.ToUserID).Error; err != nil {
				return fmt.Errorf("目标用户不存在")
			}

			transfer = &db.TicketTransfer{
				TicketID:     input.TicketID,
				FromUserID:   userID,
				ToUserID:     input.ToUserID,
				Status:       "approved",
				TransferType: "gift",
				Reason:       input.Reason,
			}

			if err := tx.Create(transfer).Error; err != nil {
				return fmt.Errorf("创建转让记录失败: %w", err)
			}

			resTicket := tx.Model(&db.Ticket{}).
				Where("id = ? AND user_id = ?", ticket.ID, userID).
				Updates(map[string]interface{}{
					"user_id":         input.ToUserID,
					"transfer_status": "approved",
					"transferred_to":  input.ToUserID,
				})
			if resTicket.Error != nil || resTicket.RowsAffected == 0 {
				return fmt.Errorf("更新票务所属人失败")
			}

			return nil
		})
		if err != nil {
			return nil, err
		}
		return transfer, nil
	}

	ticket, err := s.ticketRepo.FindByID(input.TicketID)
	if err != nil || ticket == nil {
		return nil, fmt.Errorf("票务不存在")
	}

	if ticket.UserID != userID {
		return nil, fmt.Errorf("无权转让此票务")
	}

	if ticket.Status != "paid" {
		return nil, fmt.Errorf("只有已支付的票务才能转让")
	}

	toUser, err := s.userRepo.FindByID(input.ToUserID)
	if err != nil || toUser == nil {
		return nil, fmt.Errorf("目标用户不存在")
	}

	transfer := &db.TicketTransfer{
		TicketID:     input.TicketID,
		FromUserID:   userID,
		ToUserID:     input.ToUserID,
		Status:       "approved",
		TransferType: "gift",
		Reason:       input.Reason,
	}

	if err := s.transferRepo.Create(transfer); err != nil {
		return nil, fmt.Errorf("创建转让记录失败: %w", err)
	}

	if err := s.ticketRepo.UpdateOwner(ticket.ID, input.ToUserID); err != nil {
		return nil, fmt.Errorf("更新票务失败: %w", err)
	}

	return transfer, nil
}
