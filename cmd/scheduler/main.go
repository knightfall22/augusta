// Command scheduler runs an Augusta scheduler node.
//
// It is configured entirely through environment variables: AUGUSTA_SCHEDULER_*
// (see config.LoadScheduler) and the standard OTEL_* variables (see package
// internal/telemetry).
package main

import (
	"context"
	"errors"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/knightfall22/augusta"
	"github.com/knightfall22/augusta/config"
	mongoStorage "github.com/knightfall22/augusta/internal/storage/mongodb"
	"github.com/knightfall22/augusta/internal/telemetry"
	kmsStore "github.com/knightfall22/augusta/kms/store"
)

func main() {
	ctx := context.Background()

	// Load .env for local runs. It never overrides variables that are already
	// set, and deployments provide real environment variables instead.
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Fatalf("Failed to load .env: %v", err)
	}

	cfg, err := config.LoadScheduler()
	if err != nil {
		log.Fatal(err)
	}
	if cfg.TLS == nil {
		log.Print("WARNING: AUGUSTA_SCHEDULER_TLS_* not set, workers connect over plaintext gRPC")
	}

	providers, err := telemetry.Setup(ctx, "augusta-scheduler")
	if err != nil {
		log.Fatalf("Failed to set up telemetry: %v", err)
	}
	defer providers.Shutdown(ctx)

	store, err := mongoStorage.NewMongoStore(cfg.MongoDB, cfg.MongoURI, providers.TracerProvider, providers.LoggerProvider)
	if err != nil {
		log.Fatalf("Failed to connect to task store: %v", err)
	}

	keyStore, err := kmsStore.NewMongoStore(cfg.KMSMongoDB, cfg.KMSMongoURI)
	if err != nil {
		log.Fatalf("Failed to connect to key store: %v", err)
	}

	scheduler, err := augusta.NewScheduler(augusta.SchedulerOptions{
		ID:                  cfg.ID,
		GRPCPort:            cfg.GRPCPort,
		StorageEngine:       store,
		LeaseStorage:        store,
		LeaseDuration:       int(cfg.LeaseDuration / time.Second),
		DispatcherTimeout:   int(cfg.DispatcherTimeout / time.Second),
		FaultyWorkerTimeout: cfg.FaultyWorkerTimeout,
		Logger:              providers.LoggerProvider,
		TracerProvider:      providers.TracerProvider,
		MeterProvider:       providers.MeterProvider,
		Certs:               cfg.TLS,
	})
	if err != nil {
		log.Fatalf("Failed to create scheduler: %v", err)
	}

	schedulerServer := augusta.NewSchedulerServer(
		cfg.HTTPAddr,
		scheduler,
		providers.LoggerProvider,
		providers.TracerProvider,
		providers.MeterProvider,
		cfg.APIAuth,
		keyStore,
	)

	if err := schedulerServer.Start(); err != nil {
		log.Fatalf("Failed to start scheduler server: %v", err)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	schedulerServer.Stop()

	time.Sleep(5 * time.Second)
}
