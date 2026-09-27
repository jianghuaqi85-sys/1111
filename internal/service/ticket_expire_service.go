package service

import (
	"context"
	"fmt"
	"log"
	"time"

	"order-system/internal/pkg/constants"
	"order-system/internal/pkg/db"
	"order-system/internal/pkg/redis/pkgredis"
	"order-system/internal/repository"
)

const ticketExpireDuration = 30 * time.Minute

func StartTicketExpireChecker(
	ctx context.Context,
	ticketRepo repository.TicketRepository,
	ticketTypeRepo repository.TicketTypeRepository,
	redis *pkgredis.RedisClientWrapper,
	interval time.Duration,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkExpiredTickets(ctx, ticketRepo, ticketTypeRepo, redis)
		}
	}
}

func checkExpiredTickets(
	ctx context.Context,
	ticketRepo repository.TicketRepository,
	ticketTypeRepo repository.TicketTypeRepository,
	redis *pkgredis.RedisClientWrapper,
) {
	deadline := time.Now().Add(-ticketExpireDuration)
	processedCount := 0

	for {
		tickets, err := ticketRepo.FindExpiredReserved(deadline, 100)
		if err != nil {
			log.Printf("[TICKET EXPIRE] Failed to query expired tickets: %v", err)
			return
		}

		if len(tickets) == 0 {
			return
		}

		successCount := 0
		for i := range tickets {
			if err := expireTicket(ctx, &tickets[i], ticketRepo, ticketTypeRepo, redis); err != nil {
				log.Printf("[TICKET EXPIRE] Failed to expire ticket %d: %v", tickets[i].ID, err)
			} else {
				successCount++
				log.Printf("[TICKET EXPIRE] Ticket %d expired", tickets[i].ID)
			}
		}

		processedCount += len(tickets)
		// 如果本批次没有任何票成功过期，跳出循环防止死循环，等待下一周期
		if successCount == 0 || len(tickets) < 100 || processedCount >= 1000 {
			return
		}
	}
}

func expireTicket(
	ctx context.Context,
	ticket *db.Ticket,
	ticketRepo repository.TicketRepository,
	ticketTypeRepo repository.TicketTypeRepository,
	redis *pkgredis.RedisClientWrapper,
) error {
	if ticket.Status == constants.TicketStatusExpired {
		return nil
	}

	if err := constants.IsValidTicketTransition(ticket.Status, constants.TicketStatusExpired); err != nil {
		return err
	}

	// 乐观锁检查状态：必须处于 reserved 状态才更新为 expired
	updated, err := ticketRepo.UpdateStatusWithCondition(ticket.ID, constants.TicketStatusReserved, constants.TicketStatusExpired)
	if err != nil {
		return fmt.Errorf("failed to update ticket status: %w", err)
	}
	if !updated {
		// 票务状态已改变（可能已支付或已被取消），直接跳过，不能回滚库存！
		return nil
	}

	// 明确使用 AddStock 返还库存，杜绝符号反转
	if err := ticketTypeRepo.AddStock(ticket.TicketTypeID, ticket.Quantity); err != nil {
		return fmt.Errorf("failed to rollback stock: %w", err)
	}

	// 还原 Redis 预扣库存，支持场次维度与购买数量
	if redis != nil {
		var activityID string
		if ticket.ShowID > 0 {
			activityID = fmt.Sprintf("ticket:%d:show:%d", ticket.EventID, ticket.ShowID)
		} else {
			activityID = fmt.Sprintf("ticket:%d", ticket.EventID)
		}
		_ = redis.SeckillRollbackWithQuantity(ctx, activityID,
			fmt.Sprint(ticket.TicketTypeID), fmt.Sprint(ticket.UserID), ticket.Quantity)
	}

	return nil
}
