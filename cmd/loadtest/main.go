// Command loadtest sends requests at a FIXED rate (open model) and prints
// the status counts and latency percentiles (M4.4).
//
//	go run ./cmd/loadtest -url http://localhost:8080/api/orders -rate 200 -duration 10s
//
// Open model: request N is sent at start + N/rate whether or not the earlier
// ones were answered, like real users who don't wait for each other. (A
// "closed" model, K clients that each wait for their answer before sending
// again, slows down when the server slows down, and so hides the overload.)
package main

import (
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080/api/orders", "URL to call")
	rate := flag.Int("rate", 100, "requests per second")
	duration := flag.Duration("duration", 10*time.Second, "how long to send for")
	timeout := flag.Duration("timeout", 30*time.Second, "client timeout per request")
	flag.Parse()

	if *rate < 1 {
		log.Fatal("-rate must be >= 1")
	}

	client := &http.Client{
		Timeout: *timeout,
		Transport: &http.Transport{
			// Reuse connections instead of opening one per request; the
			// default (2 idle per host) would make us measure TCP handshakes.
			MaxIdleConnsPerHost: 10_000,
		},
	}

	interval := time.Second / time.Duration(*rate)
	total := int(duration.Seconds() * float64(*rate))

	var (
		mu      sync.Mutex
		results = make([]result, 0, total)
		wg      sync.WaitGroup
	)

	log.Printf("sending %d requests to %s at %d/s for %s", total, *url, *rate, *duration)
	start := time.Now()

	for i := range total {
		// The time this request SHOULD go out. Sleeping until an absolute
		// time (not "interval after the last one") stops small delays from
		// adding up and lowering the real rate.
		at := start.Add(time.Duration(i) * interval)
		time.Sleep(time.Until(at))

		wg.Add(1)
		go func() {
			defer wg.Done()
			r := send(client, *url, at)

			mu.Lock()
			results = append(results, r)
			mu.Unlock()
		}()
	}

	wg.Wait()
	report(os.Stdout, results, time.Since(start))
}

// send does one GET and measures from the moment it was SCHEDULED until the
// whole body has arrived. Counting from the schedule (not from when the
// goroutine happened to run) means our own lateness counts as latency too,
// instead of being silently left out.
func send(client *http.Client, url string, scheduled time.Time) result {
	resp, err := client.Get(url)
	if err != nil {
		return result{status: 0, latency: time.Since(scheduled)}
	}
	defer resp.Body.Close()

	io.Copy(io.Discard, resp.Body) // the answer only "arrived" once all of it did

	return result{status: resp.StatusCode, latency: time.Since(scheduled)}
}
