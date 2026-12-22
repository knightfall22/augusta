package config

import (
	"crypto/tls"
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
)

const schedulerPrefix = "AUGUSTA_SCHEDULER_"

// Scheduler is the scheduler binary's configuration, read from
// AUGUSTA_SCHEDULER_* environment variables. Telemetry is configured
// separately through the standard OTEL_* variables.
//
// Durations use Go syntax such as "5s" or "1m". Zero values mean the library
// default.
type Scheduler struct {
	// ID identifies this node in leader election. Empty means a random UUID.
	ID string `env:"ID"`

	MongoURI string `env:"MONGO_URI,required,notEmpty"`
	MongoDB  string `env:"MONGO_DB" envDefault:"augusta"`

	// The scheduler validates API keys by reading the KMS database directly.
	// KMSMongoURI defaults to MongoURI.
	KMSMongoURI string `env:"KMS_MONGO_URI"`
	KMSMongoDB  string `env:"KMS_MONGO_DB" envDefault:"augusta-kms"`

	// HTTPAddr is the listen address of the task API.
	HTTPAddr string `env:"HTTP_ADDR" envDefault:":8080"`
	// APIAuth requires a valid KMS API key on every task API request.
	APIAuth bool `env:"API_AUTH" envDefault:"true"`

	// GRPCPort is the port workers connect to (library default 50051).
	GRPCPort int `env:"GRPC_PORT"`

	// LeaseDuration and DispatcherTimeout are passed to the library in whole
	// seconds (library defaults 60s and 5s).
	LeaseDuration       time.Duration `env:"LEASE_DURATION"`
	DispatcherTimeout   time.Duration `env:"DISPATCHER_TIMEOUT"`
	FaultyWorkerTimeout time.Duration `env:"FAULTY_WORKER_TIMEOUT"`

	// TLSFiles comes from AUGUSTA_SCHEDULER_TLS_CERT_FILE, _KEY_FILE and _CA_FILE.
	TLSFiles TLSFiles `envPrefix:"TLS_"`
	// TLS is the gRPC server's mTLS config built from TLSFiles, or nil for plaintext.
	TLS *tls.Config `env:"-"`
}

// LoadScheduler reads and validates the scheduler configuration.
func LoadScheduler() (*Scheduler, error) {
	cfg, err := env.ParseAsWithOptions[Scheduler](env.Options{Prefix: schedulerPrefix})
	if err != nil {
		return nil, fmt.Errorf("invalid scheduler configuration: %w", err)
	}

	if cfg.KMSMongoURI == "" {
		cfg.KMSMongoURI = cfg.MongoURI
	}

	if cfg.TLS, err = cfg.TLSFiles.load(schedulerPrefix+"TLS_", true); err != nil {
		return nil, fmt.Errorf("invalid scheduler configuration: %w", err)
	}
	return &cfg, nil
}
