// Command kms runs the Augusta key management service.
//
// It is configured through AUGUSTA_KMS_* environment variables; see
// config.LoadKMS.
package main

import (
	"errors"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/knightfall22/augusta/config"
	"github.com/knightfall22/augusta/kms"
	"github.com/knightfall22/augusta/kms/store"
)

func main() {
	// Load .env for local runs. It never overrides variables that are already
	// set, and deployments provide real environment variables instead.
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Fatalf("Failed to load .env: %v", err)
	}

	cfg, err := config.LoadKMS()
	if err != nil {
		log.Fatal(err)
	}

	kmStore, err := store.NewMongoStore(cfg.MongoDB, cfg.MongoURI)
	if err != nil {
		log.Fatalf("Failed to connect to key store: %v", err)
	}

	keyServer := kms.NewAugustaKMS(cfg.HTTPAddr, kmStore)

	if err := keyServer.Start(); err != nil {
		log.Fatalf("Failed to start KMS: %v", err)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	keyServer.Stop()

	time.Sleep(5 * time.Second)
}
