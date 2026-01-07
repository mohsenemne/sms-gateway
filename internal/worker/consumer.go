package worker

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"gitlab.com/mohsenemne/sms-gateway/internal/queue"
	"gitlab.com/mohsenemne/sms-gateway/internal/store"
)

type Consumer struct {
	q   queue.Queue
	db  store.Store
	ttl time.Duration // lease TTL
	bkt queue.TokenBucketStore
}

func NewConsumer(q queue.Queue, st store.Store, ttl time.Duration) Worker {
	return &Consumer{
		q:   q,
		db:  st,
		ttl: ttl,
		bkt: queue.NewTokenBucketStore(),
	}
}

func (c *Consumer) Start(ctx context.Context) {
	go c.requeueStaleLoop(ctx, store.LaneExpress)
	go c.requeueStaleLoop(ctx, store.LaneNormal)

	for {
		select {
		case <-ctx.Done():
			return
		default:
			if c.processLane(ctx, store.LaneExpress) {
				continue
			}
			c.processLane(ctx, store.LaneNormal)
		}
	}
}

func (c *Consumer) processLane(ctx context.Context, lane store.MessageLane) bool {
	clientID, err := c.q.LeaseClient(ctx, lane)
	if err != nil || clientID == "" {
		return false
	}

	b := c.bkt.Get(clientID)
	if !b.Allow(10) {
		c.q.ReleaseClient(ctx, lane, clientID)
		return false
	}

	msgIDs, err := c.q.PopFromClient(ctx, lane, clientID, 10)
	if err != nil || len(msgIDs) == 0 {
		c.q.RemoveClient(ctx, lane, clientID)
		return false
	}

	for _, msgID := range msgIDs {
		// Simulate sending (replace with real provider)
		c.sendMessage(msgID)

		if err := c.db.MarkSent(msgID); err != nil {
			log.Println("MarkSent error:", err)
		}
	}

	if c.q.HasMore(ctx, lane, clientID) {
		c.q.ReleaseClient(ctx, lane, clientID)
	} else {
		c.q.RemoveClient(ctx, lane, clientID)
	}

	return true
}

func (c *Consumer) requeueStaleLoop(ctx context.Context, lane store.MessageLane) {
	ticker := time.NewTicker(c.ttl / 2)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.q.RequeueStale(ctx, lane, c.ttl)
		}
	}
}

func (c *Consumer) sendMessage(msgID string) {
	dir := "output"

	m, err := c.db.GetMessage(msgID)

	os.MkdirAll("output", 0755)
	path := filepath.Join(dir, m.ClientID)

	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer file.Close()

	line := fmt.Sprintf("%v TO: %s - %s", m.UpdatedAt, m.To, m.Body)
	fmt.Fprintln(file, line)
}
