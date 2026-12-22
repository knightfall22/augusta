package main

import (
	"context"
	"errors"
	"io/fs"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"

	"github.com/joho/godotenv"
	"github.com/knightfall22/augusta"
	"github.com/knightfall22/augusta/internal/domain"
	"github.com/knightfall22/augusta/internal/telemetry"
)

type Processor struct {
}

func (p Processor) Process(ctx context.Context, task *domain.Task) error {
	//randomly throw an error
	if rand.Intn(10) == 0 {
		return errors.New("failed to process task")
	}

	log.Printf("Processing Task: %s", task.ID)
	return nil
}

// main is an example worker. A real deployment builds its own binary around
// its own Processor, configured the same way: AUGUSTA_WORKER_* variables (see
// config.LoadWorker) and the standard OTEL_* variables.
func main() {
	ctx := context.Background()

	// Load .env for local runs. It never overrides variables that are already
	// set, and deployments provide real environment variables instead.
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Fatalf("Failed to load .env: %v", err)
	}

	opts, err := augusta.WorkerOptsFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	if opts.Certs == nil {
		log.Print("WARNING: AUGUSTA_WORKER_TLS_* not set, connecting to the scheduler over plaintext gRPC")
	}

	providers, err := telemetry.Setup(ctx, "augusta-worker")
	if err != nil {
		log.Fatalf("Failed to set up telemetry: %v", err)
	}
	defer providers.Shutdown(ctx)

	opts.Processor = Processor{}
	opts.Logger = providers.LoggerProvider
	opts.TracerProvider = providers.TracerProvider

	worker, err := augusta.NewWorker(opts)
	if err != nil {
		log.Fatal(err)
	}

	if err := worker.Start(ctx); err != nil {
		log.Fatal(err)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	select {
	case <-quit:
		worker.Close()
	case <-worker.Done():
		// The worker doesn't reconnect. Exit non-zero so a supervisor (e.g.
		// Kubernetes) restarts it and it dials the scheduler again.
		log.Print("Lost the session with the scheduler, exiting")
		worker.Close()
		providers.Shutdown(ctx) // os.Exit skips deferred calls; flush telemetry first
		os.Exit(1)
	}
}
