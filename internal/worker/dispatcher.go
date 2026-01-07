package worker

import (
	"context"
	"fmt"
	"time"

	"gitlab.com/mohsenemne/sms-gateway/internal/queue"
	"gitlab.com/mohsenemne/sms-gateway/internal/store"
	"gitlab.com/mohsenemne/sms-gateway/pkg/logger"
)

type dispatcher struct {
	q            queue.Queue
	db           store.Store
	pollInterval time.Duration
	batchSize    int
}

func NewDispatcher(q queue.Queue, db store.Store, pollInterval time.Duration, batchSize int) Worker {
	return &dispatcher{
		q:            q,
		db:           db,
		pollInterval: pollInterval,
		batchSize:    batchSize,
	}
}

func (d *dispatcher) Start(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if err := d.dispatchBatch(ctx); err != nil {
			logger.Log.Errorf("dispatcher error: %v", err)
		}

		time.Sleep(d.pollInterval)
	}
}

func (d *dispatcher) dispatchBatch(ctx context.Context) error {
	tx, err := d.db.GetTX()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	messages, err := d.db.GetUnDispatchedMessagesForUpdate(tx, d.batchSize)
	if err != nil {
		return err
	}

	if len(messages) == 0 {
		return nil
	}

	for _, msg := range messages {
		err := d.q.Push(ctx, msg.Lane, msg.ClientID, msg.ID)
		if err != nil {
			return fmt.Errorf("failed to enqueue msg %s: %w", msg.ID, err)
		}
	}

	ids := make([]string, len(messages))
	for i, msg := range messages {
		ids[i] = msg.ID
	}

	if err = d.db.MarkQueued(tx, ids); err != nil {
		return err
	}

	return tx.Commit()
}
