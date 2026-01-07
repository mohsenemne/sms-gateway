package queue

import (
	"context"
	"time"

	"gitlab.com/mohsenemne/sms-gateway/internal/store"
)

type Queue interface {
	Push(ctx context.Context, lane store.MessageLane, clientID, msgID string) error
	LeaseClient(ctx context.Context, lane store.MessageLane) (string, error)
	PopFromClient(ctx context.Context, lane store.MessageLane, clientID string, n int64) ([]string, error)
	ReleaseClient(ctx context.Context, lane store.MessageLane, clientID string) error
	RemoveClient(ctx context.Context, lane store.MessageLane, clientID string)
	RequeueStale(ctx context.Context, lane store.MessageLane, ttl time.Duration) error
	HasMore(ctx context.Context, lane store.MessageLane, clientID string) bool
}
