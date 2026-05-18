package ratelimiter

import (
	"sync"
	"time"
)

type Bucket struct {
	capacity   int
	refillRate float64
	tokens     float64
	mu         sync.Mutex
	lastRefill time.Time
}

func newBucket(capacity int, refillRate float64) *Bucket {
	return &Bucket{
		capacity:   capacity,
		refillRate: refillRate,
		tokens:     float64(capacity), // Fill the tokens initially
		lastRefill: time.Now(),
	}
}

// AllowNTokens consumes N Tokens if allowed, returns true if allowed, or else false
func (b *Bucket) AllowNTokens(n int) bool {
	b.mu.Lock()         // Lock bucket before our transaction
	defer b.mu.Unlock() //Unlock at the end
	now := time.Now()
	elapsed_seconds := now.Sub(b.lastRefill).Seconds()
	b.tokens = b.tokens + elapsed_seconds*b.refillRate //V.Imp - Lazy Refill
	if b.tokens > float64(b.capacity) {
		b.tokens = float64(b.capacity)
	}
	b.lastRefill = now
	if b.tokens >= float64(n) {
		b.tokens = b.tokens - float64(n)
		return true
	}
	return false
}

func (b *Bucket) AllowOneToken() bool {
	return b.AllowNTokens(1)
}

// GetCurrentTokens returns the current token count
func (b *Bucket) GetCurrentTokens() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	elapsed_seconds := now.Sub(b.lastRefill).Seconds()
	tokens := b.tokens + elapsed_seconds*b.refillRate
	if tokens > float64(b.capacity) {
		tokens = float64(b.capacity)
	}
	return tokens
}
