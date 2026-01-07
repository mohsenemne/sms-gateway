package queue

import (
	"sync"
	"time"
)

type TokenBucket interface {
	Allow(n float64) bool
}

type tokenBucket struct {
	mu       sync.Mutex
	tokens   float64
	capacity float64
	refill   float64 // tokens per second
	last     time.Time
}

func NewTokenBucket(rate, capacity float64) TokenBucket {
	return &tokenBucket{
		tokens:   capacity,
		capacity: capacity,
		refill:   rate,
		last:     time.Now(),
	}
}

func (b *tokenBucket) Allow(n float64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(b.last).Seconds()
	b.last = now

	b.tokens += elapsed * b.refill
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}

	if b.tokens >= n {
		b.tokens -= n
		return true
	}
	return false
}

type TokenBucketStore interface {
	Get(clientID string) TokenBucket
}

type tokenBucketStore struct {
	mu      sync.Mutex
	buckets map[string]TokenBucket
}

func NewTokenBucketStore() TokenBucketStore {
	return &tokenBucketStore{
		buckets: make(map[string]TokenBucket),
	}
}

func (s *tokenBucketStore) Get(clientID string) TokenBucket {
	s.mu.Lock()
	defer s.mu.Unlock()

	if b, ok := s.buckets[clientID]; ok {
		return b
	}

	// default quota (can load from DB)
	b := NewTokenBucket(20, 20) // 20 msgs/sec burst 20
	s.buckets[clientID] = b
	return b
}
