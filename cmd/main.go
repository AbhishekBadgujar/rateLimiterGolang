// Command server is a demo HTTP server using the ratelimit middleware.
//
//	go run ./cmd/server
//	# In another terminal, hammer it:
//	for i in $(seq 1 15); do curl -i -s localhost:8080/hello | head -1; done
package main

import (
	"fmt"
	"log"
	"net/http"
	"time"

	ratelimiter "github.com/AbhishekBadgujar/rateLimiterGolang/internals"
)

func main() {
	// 5-request burst, refilling at 1 req/sec, per IP.
	// Idle IPs forgotten after 10 minutes.
	limiter := ratelimiter.NewLimiter(5, 1.0, 10*time.Minute)
	defer limiter.Stop()

	mux := http.NewServeMux()
	mux.HandleFunc("/hello", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "hello")
	})

	// You could swap IPKeyFunc for an API-key keyer here:
	//   keyFn := func(r *http.Request) string { return r.Header.Get("X-API-Key") }
	handler := limiter.Middleware(ratelimiter.IPKeyFunc(false))(mux)

	addr := ":8080"
	log.Printf("listening on %s (burst=5, rate=1/s per IP)", addr)
	log.Fatal(http.ListenAndServe(addr, handler))
}
