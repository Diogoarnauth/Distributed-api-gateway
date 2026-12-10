// Command slowupstream is a fake backend for load tests (M4.4): every request
// takes -delay to answer, and at most -max requests are worked on at the
// same time. Extra requests wait inside, with no limit, like a service whose
// database pool is full. So its capacity is max / delay requests per second
// (Little's law): 20 / 50ms = 400 req/s.
//
//	go run ./cmd/slowupstream -addr :8081 -delay 50ms -max 20
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"
)

func main() {
	addr := flag.String("addr", ":8081", "listen address")
	delay := flag.Duration("delay", 50*time.Millisecond, "time to answer each request")
	max := flag.Int("max", 20, "requests worked on at the same time (0 = no limit)")
	flag.Parse()

	var workers chan struct{}
	if *max > 0 {
		workers = make(chan struct{}, *max)
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if workers != nil {
			select {
			case workers <- struct{}{}: // wait for a free worker
				defer func() { <-workers }()
			case <-r.Context().Done(): // the gateway gave up on us
				return
			}
		}

		select {
		case <-time.After(*delay): // "do the work"
		case <-r.Context().Done():
			return
		}

		fmt.Fprintln(w, "ok")
	})

	log.Printf("slow upstream on %s: delay %s, max %d at once", *addr, *delay, *max)
	log.Fatal(http.ListenAndServe(*addr, handler))
}
