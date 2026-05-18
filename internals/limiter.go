package ratelimiter

import (
	"sync"
	"time"
)

// Limiter manages one Bucket per key (e.g. per API key or IP address).
//
// It uses sync.Map for lock-free reads on the hot path and periodically
// evicts idle buckets to keep memory bounded. Without eviction, a long-
// running service serving many unique IPs would accumulate buckets forever.
type Limiter struct {
	capacity   int
	refillRate float64
	idleAfter  time.Duration

	buckets sync.Map // map[string]*entry

	stopOnce sync.Once
	stopCh   chan struct{}
}

// entry holds a bucket plus the last time we saw activity for it.
// lastSeen has its own mutex so the hot Allow() path and the evictor's
// sweep don't contend on the bucket's lock.
type entry struct {
	bucket *Bucket

	mu       sync.Mutex
	lastSeen time.Time
}

func (e *entry) touch(now time.Time) {
	e.mu.Lock()
	e.lastSeen = now
	e.mu.Unlock()
}

func (e *entry) idleFor(now time.Time) time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return now.Sub(e.lastSeen)
}

// NewLimiter builds a per-key limiter. idleAfter controls when an unused
// bucket is evicted; pass 0 to disable eviction.
func NewLimiter(capacity int, refillRate float64, idleAfter time.Duration) *Limiter {
	l := &Limiter{
		capacity:   capacity,
		refillRate: refillRate,
		idleAfter:  idleAfter,
		stopCh:     make(chan struct{}),
	}
	if idleAfter > 0 {
		go l.evictLoop()
	}
	return l
}

// Allow checks whether the request for the given key is permitted.
func (l *Limiter) Allow(key string) bool {
	e := l.getOrCreate(key)
	e.touch(time.Now())
	return e.bucket.AllowOneToken()
}

// Remaining returns approximate tokens left for the key. Useful for
// X-RateLimit-Remaining response headers.
func (l *Limiter) Remaining(key string) float64 {
	e := l.getOrCreate(key)
	return e.bucket.GetCurrentTokens()
}

func (l *Limiter) getOrCreate(key string) *entry {
	// Fast path: existing bucket.
	if v, ok := l.buckets.Load(key); ok {
		return v.(*entry)
	}
	// Slow path: create. LoadOrStore handles the race where two goroutines
	// create simultaneously — only one new bucket is kept.
	newEntry := &entry{
		bucket:   newBucket(l.capacity, l.refillRate),
		lastSeen: time.Now(),
	}
	actual, _ := l.buckets.LoadOrStore(key, newEntry)
	return actual.(*entry)
}

// Stop terminates the background eviction goroutine. Safe to call multiple times.
func (l *Limiter) Stop() {
	l.stopOnce.Do(func() { close(l.stopCh) })
}

func (l *Limiter) evictLoop() {
	// Sweep at 1/4 the idle interval — frequent enough to bound memory,
	// infrequent enough to be cheap.
	tick := time.NewTicker(l.idleAfter / 4)
	defer tick.Stop()
	for {
		select {
		case <-l.stopCh:
			return
		case now := <-tick.C:
			l.buckets.Range(func(k, v any) bool {
				e := v.(*entry)
				if e.idleFor(now) > l.idleAfter {
					l.buckets.Delete(k)
				}
				return true
			})
		}
	}
}
