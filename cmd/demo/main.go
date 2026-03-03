package main

import (
	"context"
	"fmt"
	"github.com/paerx/unison/idempotent"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	mgr := idempotent.New(
		idempotent.WithTTL(2*time.Second),
		idempotent.WithCleanerInterval(500*time.Millisecond),
		idempotent.WithOnlyCacheSuccess(true),
	)
	defer mgr.Close()

	var executions atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()

			result, err := idempotent.DoTyped[string](mgr, context.Background(), "user:42", func(ctx context.Context) (string, error) {
				n := executions.Add(1)
				time.Sleep(200 * time.Millisecond)
				return fmt.Sprintf("profile-loaded-%d", n), nil
			})

			fmt.Printf("worker=%d result=%v err=%v\n", worker, result, err)
		}(i)
	}

	wg.Wait()

	cached, err := idempotent.DoTyped[string](mgr, context.Background(), "user:42", func(ctx context.Context) (string, error) {
		return "should-not-run", nil
	})

	fmt.Printf("cached result=%v err=%v stats=%+v\n", cached, err, mgr.Stats())
}

//type DeductResult struct {
//	OrderID    string
//	UserID     int64
//	Deducted   int64
//	NewBalance int64
//}
//
//func (s *Service) DeductBalance(
//	ctx context.Context,
//	reqID string,
//	userID int64,
//	amount int64,
//) (DeductResult, error) {
//	key := "deduct:" + reqID
//
//	return idempotent.DoTyped[DeductResult](s.unison, ctx, key, func(ctx context.Context) (DeductResult, error) {
//		return s.repo.WithTx(ctx, func(txCtx context.Context) (DeductResult, error) {
//			balance, err := s.repo.GetBalanceForUpdate(txCtx, userID)
//			if err != nil {
//				return DeductResult{}, err
//			}
//			if balance < amount {
//				return DeductResult{}, errors.New("insufficient balance")
//			}
//
//			newBalance := balance - amount
//			if err := s.repo.UpdateBalance(txCtx, userID, newBalance); err != nil {
//				return DeductResult{}, err
//			}
//
//			orderID, err := s.repo.CreateDeductLog(txCtx, reqID, userID, amount, newBalance)
//			if err != nil {
//				return DeductResult{}, err
//			}
//
//			return DeductResult{
//				OrderID:    orderID,
//				UserID:     userID,
//				Deducted:   amount,
//				NewBalance: newBalance,
//			}, nil
//		})
//	})
//}
