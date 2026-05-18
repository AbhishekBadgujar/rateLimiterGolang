package ratelimiter

import (
	"net"
	"net/http"
	"strconv"
)

// KeyFunc derives a rate-limit key from a request. Common choices:
//   - API key from header (best — most identifying)
//   - Authenticated user ID (good)
//   - Client IP (fallback for unauthenticated endpoints)
type KeyFunc func(*http.Request) string

// IPKeyFunc keys on the client IP, respecting X-Forwarded-For if present.
// Only trust X-Forwarded-For if your service sits behind a known proxy —
// otherwise clients can spoof it to bypass limits.
func IPKeyFunc(trustForwardedFor bool) KeyFunc {
	return func(r *http.Request) string {
		if trustForwardedFor {
			if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
				// First IP in the list is the original client.
				for i := 0; i < len(xff); i++ {
					if xff[i] == ',' {
						return xff[:i]
					}
				}
				return xff
			}
		}
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			return r.RemoteAddr
		}
		return host
	}
}

// Middleware wraps next with rate limiting. On reject it writes a 429 with
// standard Retry-After and X-RateLimit-* headers and does NOT call next.
func (l *Limiter) Middleware(keyFn KeyFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := keyFn(r)

			// Always advertise the limit; helps well-behaved clients pace themselves.
			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(l.capacity))

			if !l.Allow(key) {
				// Time until one token is available again.
				retryAfter := int(1.0/l.refillRate + 0.999) // ceil
				if retryAfter < 1 {
					retryAfter = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
				w.Header().Set("X-RateLimit-Remaining", "0")
				http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
				return
			}

			remaining := l.Remaining(key)
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(int(remaining)))
			next.ServeHTTP(w, r)
		})
	}
}
