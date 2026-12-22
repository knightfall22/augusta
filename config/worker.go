package config

import (
	"crypto/tls"
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
)

const workerPrefix = "AUGUSTA_WORKER_"

// Worker is a worker's configuration, read from AUGUSTA_WORKER_* environment
// variables. Most programs should call augusta.WorkerOptsFromEnv instead,
// which returns ready-to-use augusta.WorkerOpts.
//
// Durations use Go syntax such as "5s" or "1m". Zero values mean the library
// default.
type Worker struct {
	// ID identifies the worker to the scheduler. Empty means a random UUID.
	ID string `env:"ID"`
	// SchedulerAddr is the scheduler's gRPC address, e.g. "scheduler:50051".
	SchedulerAddr string `env:"SCHEDULER_ADDR,required,notEmpty"`
	// Tags is comma-separated, e.g. "gpu,linux".
	Tags []string `env:"TAGS"`

	HeartbeatInterval          time.Duration `env:"HEARTBEAT_INTERVAL"`
	ActiveTaskHeartbeatTimeout time.Duration `env:"ACTIVE_TASK_HEARTBEAT_TIMEOUT"`
	BatchTask                  bool          `env:"BATCH_TASK"`
	BatchTaskTimeout           time.Duration `env:"BATCH_TASK_TIMEOUT"`
	BatchMaxSize               int           `env:"BATCH_MAX_SIZE"`

	// TLSFiles comes from AUGUSTA_WORKER_TLS_CERT_FILE, _KEY_FILE, _CA_FILE
	// and _SERVER_NAME.
	TLSFiles TLSFiles `envPrefix:"TLS_"`
	// TLS is the mTLS config for the scheduler connection built from TLSFiles,
	// or nil for plaintext.
	TLS *tls.Config `env:"-"`
}

// LoadWorker reads and validates the worker configuration.
func LoadWorker() (*Worker, error) {
	cfg, err := env.ParseAsWithOptions[Worker](env.Options{Prefix: workerPrefix})
	if err != nil {
		return nil, fmt.Errorf("invalid worker configuration: %w", err)
	}

	if cfg.TLS, err = cfg.TLSFiles.load(workerPrefix+"TLS_", false); err != nil {
		return nil, fmt.Errorf("invalid worker configuration: %w", err)
	}
	return &cfg, nil
}
