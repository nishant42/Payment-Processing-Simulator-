package utils

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// SetupGracefulShutdown listens for termination signals and cancels the context
func SetupGracefulShutdown() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)

	go func() {
		oscall := <-c
		log.Printf("Received signal: %v. Initiating graceful shutdown...", oscall)
		cancel()

		// If another signal is received, force exit
		<-c
		log.Fatalf("Received second signal, forcing exit...")
	}()

	return ctx, cancel
}

// WaitForShutdown blocks until the context is done, then executes cleanup functions
func WaitForShutdown(ctx context.Context, timeout time.Duration, cleanup ...func() error) {
	<-ctx.Done()
	log.Println("Context cancelled, running cleanup tasks...")

	cleanCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	done := make(chan struct{})
	go func() {
		for _, fn := range cleanup {
			if err := fn(); err != nil {
				log.Printf("Clean up error: %v", err)
			}
		}
		done <- struct{}{}
	}()

	select {
	case <-cleanCtx.Done():
		log.Println("Cleanup timeout exceeded")
	case <-done:
		log.Println("Cleanup finished gracefully")
	}
}
