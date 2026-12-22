package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestLoadSchedulerDefaults(t *testing.T) {
	t.Setenv("AUGUSTA_SCHEDULER_MONGO_URI", "mongodb://db:27017")

	cfg, err := LoadScheduler()
	if err != nil {
		t.Fatalf("LoadScheduler() error = %v", err)
	}

	if cfg.MongoDB != "augusta" || cfg.KMSMongoDB != "augusta-kms" {
		t.Errorf("Unexpected database defaults: %q, %q", cfg.MongoDB, cfg.KMSMongoDB)
	}
	if cfg.KMSMongoURI != cfg.MongoURI {
		t.Errorf("KMSMongoURI = %q, want it to default to MongoURI", cfg.KMSMongoURI)
	}
	if cfg.HTTPAddr != ":8080" || !cfg.APIAuth {
		t.Errorf("Unexpected HTTP defaults: addr %q, auth %v", cfg.HTTPAddr, cfg.APIAuth)
	}
	if cfg.GRPCPort != 0 || cfg.LeaseDuration != 0 || cfg.DispatcherTimeout != 0 || cfg.FaultyWorkerTimeout != 0 {
		t.Errorf("Expected zero values so library defaults apply, got %+v", cfg)
	}
	if cfg.TLS != nil {
		t.Error("Expected nil TLS when no TLS variables are set")
	}
}

func TestLoadSchedulerReportsAllErrors(t *testing.T) {
	t.Setenv("AUGUSTA_SCHEDULER_GRPC_PORT", "not-a-port")
	t.Setenv("AUGUSTA_SCHEDULER_LEASE_DURATION", "5")

	_, err := LoadScheduler()
	if err == nil {
		t.Fatal("Expected an error")
	}

	// caarlos0/env names missing variables, but reports parse errors by Go field name.
	for _, want := range []string{
		"AUGUSTA_SCHEDULER_MONGO_URI",
		`"GRPCPort"`,
		`"LeaseDuration"`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Error %q does not mention %q", err, want)
		}
	}
}

func TestLoadSchedulerDurations(t *testing.T) {
	t.Setenv("AUGUSTA_SCHEDULER_MONGO_URI", "mongodb://db:27017")
	t.Setenv("AUGUSTA_SCHEDULER_LEASE_DURATION", "1m")
	t.Setenv("AUGUSTA_SCHEDULER_FAULTY_WORKER_TIMEOUT", "1500ms")

	cfg, err := LoadScheduler()
	if err != nil {
		t.Fatalf("LoadScheduler() error = %v", err)
	}
	if cfg.LeaseDuration != time.Minute {
		t.Errorf("LeaseDuration = %v, want 1m", cfg.LeaseDuration)
	}
	if cfg.FaultyWorkerTimeout != 1500*time.Millisecond {
		t.Errorf("FaultyWorkerTimeout = %v, want 1.5s", cfg.FaultyWorkerTimeout)
	}
}

func TestLoadWorker(t *testing.T) {
	t.Setenv("AUGUSTA_WORKER_SCHEDULER_ADDR", "scheduler:50051")
	t.Setenv("AUGUSTA_WORKER_TAGS", "gpu,linux")
	t.Setenv("AUGUSTA_WORKER_BATCH_TASK", "true")
	t.Setenv("AUGUSTA_WORKER_HEARTBEAT_INTERVAL", "3s")

	cfg, err := LoadWorker()
	if err != nil {
		t.Fatalf("LoadWorker() error = %v", err)
	}
	if strings.Join(cfg.Tags, "|") != "gpu|linux" {
		t.Errorf("Tags = %q, want [gpu linux]", cfg.Tags)
	}
	if !cfg.BatchTask || cfg.HeartbeatInterval != 3*time.Second {
		t.Errorf("Unexpected worker config: %+v", cfg)
	}
}

func TestLoadKMSRequiresMongoURI(t *testing.T) {
	if _, err := LoadKMS(); err == nil || !strings.Contains(err.Error(), "AUGUSTA_KMS_MONGO_URI") {
		t.Fatalf("Expected missing AUGUSTA_KMS_MONGO_URI error, got %v", err)
	}
}

func TestPartialTLSIsRejected(t *testing.T) {
	t.Setenv("AUGUSTA_WORKER_SCHEDULER_ADDR", "scheduler:50051")
	t.Setenv("AUGUSTA_WORKER_TLS_CERT_FILE", "/certs/client.pem")

	_, err := LoadWorker()
	if err == nil {
		t.Fatal("Expected an error when only some TLS files are set")
	}
	for _, want := range []string{"AUGUSTA_WORKER_TLS_KEY_FILE", "AUGUSTA_WORKER_TLS_CA_FILE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Error %q does not mention %q", err, want)
		}
	}
}

func TestTLSLoadsFromEnv(t *testing.T) {
	for _, f := range []string{CAFile, ServerCertFile, ServerKeyFile, ClientCertFile, ClientKeyFile} {
		if _, err := os.Stat(f); err != nil {
			t.Skipf("Missing %s, run `make gencert`: %v", f, err)
		}
	}

	t.Setenv("AUGUSTA_SCHEDULER_MONGO_URI", "mongodb://db:27017")
	t.Setenv("AUGUSTA_SCHEDULER_TLS_CERT_FILE", ServerCertFile)
	t.Setenv("AUGUSTA_SCHEDULER_TLS_KEY_FILE", ServerKeyFile)
	t.Setenv("AUGUSTA_SCHEDULER_TLS_CA_FILE", CAFile)

	scheduler, err := LoadScheduler()
	if err != nil {
		t.Fatalf("LoadScheduler() error = %v", err)
	}
	if scheduler.TLS == nil || scheduler.TLS.ClientCAs == nil || len(scheduler.TLS.Certificates) != 1 {
		t.Fatal("Expected a server TLS config with a certificate and client CAs")
	}

	t.Setenv("AUGUSTA_WORKER_SCHEDULER_ADDR", "localhost:50051")
	t.Setenv("AUGUSTA_WORKER_TLS_CERT_FILE", ClientCertFile)
	t.Setenv("AUGUSTA_WORKER_TLS_KEY_FILE", ClientKeyFile)
	t.Setenv("AUGUSTA_WORKER_TLS_CA_FILE", CAFile)
	t.Setenv("AUGUSTA_WORKER_TLS_SERVER_NAME", "localhost")

	worker, err := LoadWorker()
	if err != nil {
		t.Fatalf("LoadWorker() error = %v", err)
	}
	if worker.TLS == nil || worker.TLS.RootCAs == nil || worker.TLS.ServerName != "localhost" {
		t.Fatal("Expected a client TLS config with root CAs and server name")
	}
}
