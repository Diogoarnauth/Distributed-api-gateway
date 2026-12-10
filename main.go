package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"distributed-api-gateway/internal/config"
)

// shutdownTimeout is how long a graceful shutdown waits for in-flight
// requests to finish. It is larger than defaultRequestTimeout (gateway.go), so any
// request that was already running, retries included, has time to complete.
// It also fits in Kubernetes' default 30s grace period before SIGKILL.
const shutdownTimeout = 20 * time.Second

func main() {
	configPath := flag.String("config", "config.json", "path to the routes config file")
	addr := flag.String("addr", ":8080", "address to listen on")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("Loaded %d routes", len(cfg.Routes))

	gateway, err := NewGateway(*cfg, DefaultOptions())
	if err != nil {
		log.Fatal(err)
	}
	defer gateway.Close()

	server := &http.Server{
		Addr:    *addr,
		Handler: newMux(gateway, cfg.Routes),
		// Client -> gateway limits (gateway -> upstream ones are in transport.go).
		// ReadHeaderTimeout: max time to receive the request headers (Slowloris).
		ReadHeaderTimeout: 5 * time.Second,
		// ReadTimeout: max time to read the whole request, headers + body.
		ReadTimeout: 30 * time.Second,
		// IdleTimeout: how long a keep-alive connection may sit unused
		// between two requests before the server closes it.
		IdleTimeout: 60 * time.Second,
		// No WriteTimeout on purpose: it would also cut off slow but valid
		// upstream responses (and streams). The upstream wait is already
		// limited by responseHeaderTimeout in transport.go.
	}

	// Graceful shutdown (M3.4). SIGINT (Ctrl+C) and SIGTERM (docker stop,
	// Kubernetes, kill <pid>) no longer kill the process at once: they cancel
	// this context instead, so we can stop calmly. SIGKILL (kill -9) can't be
	// caught; nothing can be done about it.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The server runs in its own goroutine so main is free to wait for the
	// signal. If it fails to start (e.g. port already in use), the error
	// comes back through the channel.
	serverErr := make(chan error, 1)

	go func() {
		log.Printf("Gateway running on %s", *addr)
		serverErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		// ListenAndServe only returns ErrServerClosed after Shutdown/Close;
		// anything else here means the server could not run at all.
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
		return

	case <-ctx.Done():
	}

	// Restore the default signal behavior: a second Ctrl+C now kills the
	// process immediately, for when you don't want to wait.
	stop()

	log.Printf("Shutdown signal received: finishing in-flight requests (up to %s)", shutdownTimeout)

	// Shutdown closes the listener (no new connections), closes idle
	// keep-alive connections, then waits for active requests to finish.
	// It does NOT cancel them; it only waits, up to shutdownCtx's deadline.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		// Deadline passed with requests still running: cut them off.
		log.Printf("Graceful shutdown timed out (%v): forcing remaining connections closed", err)
		server.Close()
	}

	log.Println("Gateway stopped")
}
