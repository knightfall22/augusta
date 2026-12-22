package augusta

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"log"
	"math/big"
	"math/rand"
	"net"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/knightfall22/augusta/config"
	"github.com/knightfall22/augusta/internal"
	"github.com/knightfall22/augusta/internal/domain"
	"github.com/sirupsen/logrus"
)

type TestHarness struct {
	//List of schedulers parcipating in the election
	scheduler []*Scheduler

	//Number of schedulers
	n int

	t *testing.T
}

type testHarnessOptions struct {
	StorageEngine     internal.StorageEngine
	LeaseStore        internal.LeaseStorage
	DispatcherTimeout int

	// Certs enables mTLS on every scheduler's gRPC server when non-nil.
	Certs *tls.Config
}

func NewTestHarness(t *testing.T, n int, opts testHarnessOptions) *TestHarness {
	schedulers := make([]*Scheduler, n)

	logger := logrus.New()
	logger.SetFormatter(&logrus.JSONFormatter{})
	for id := range n {
		schedulers[id], _ = NewScheduler(SchedulerOptions{
			ID:            fmt.Sprintf("%d", id),
			StorageEngine: opts.StorageEngine,
			LeaseStorage:  opts.LeaseStore,
			LeaseDuration: 10,
			// Logger:            logger,
			GRPCPort:          50051 + id + 1,
			DispatcherTimeout: opts.DispatcherTimeout,
			Certs:             opts.Certs,
		})
	}

	for _, sh := range schedulers {
		sh.Start()
	}

	return &TestHarness{
		scheduler: schedulers,
		n:         n,
		t:         t,
	}
}

// CheckLeader waits for exactly one scheduler to report Leader and returns its
// ID. The elector first tries for the lease after 50-100% of the lease duration
// (10s here), so allow two lease durations.
func (th *TestHarness) CheckLeader() string {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		leaderID := ""
		for _, s := range th.scheduler {
			if s.GetState() == Leader {
				if leaderID != "" {
					th.t.Fatalf("Multiple leaders found")
				}
				leaderID = s.ID
			}
		}
		if leaderID != "" {
			return leaderID
		}
		sleepMs(100)
	}
	th.t.Fatalf("Leader not found")
	return ""
}

func (th *TestHarness) StopScheduler(id string) {
	for _, s := range th.scheduler {
		if s.ID == id {
			s.Stop()
		}

	}
}

// Picks a scheduler at random and adds task to it. Returns the ids of added tasks
func (th *TestHarness) AddTask(tasks []*domain.AddTask) []string {
	rndIdx := rand.Intn(th.n)

	sch := th.scheduler[rndIdx]

	ids := make([]string, len(tasks))
	for i, tsk := range tasks {
		if err := sch.AddTask(context.Background(), tsk); err != nil {
			th.t.Fatalf("failed to add task: %v", err)
		}
		ids[i] = tsk.ID
	}

	return ids
}

type TaskGenOptions struct {
	TaskType     string
	N            int
	Schedule     string
	Epsilon      string
	Retries      int
	Reoccurrence int
	Command      []byte
}

func generateDummyTasks(opts TaskGenOptions) []*domain.AddTask {
	tasks := make([]*domain.AddTask, opts.N)
	for i := range tasks {
		tasks[i] = &domain.AddTask{
			ID:           uuid.New().String(),
			TaskType:     opts.TaskType,
			Schedule:     opts.Schedule,
			Epsilon:      opts.Epsilon,
			Retries:      opts.Retries,
			Reoccurrence: opts.Reoccurrence,
			Command:      opts.Command,
		}
	}
	return tasks
}

func (th *TestHarness) Report(id string) (state, string) {
	for _, s := range th.scheduler {
		if s.ID == id {
			return s.GetState(), s.listener.Addr().String()
		}
	}
	return 0, ""
}

func (th *TestHarness) Stop() {
	for _, s := range th.scheduler {
		s.StorageEngine.Flush(context.Background())
		s.Elector.LeaseStorage.Flush(context.Background())
		s.Stop()
	}
}

func sleepMs(n int) {
	time.Sleep(time.Duration(n) * time.Millisecond)
}

type WorkerTestHarness struct {
	workers []*Worker

	n int
	t *testing.T
}

type workerTestOptions struct {
	WorkerHeartbeatInterval      time.Duration
	BatchTask                    bool
	BatchTaskTimeout             time.Duration
	BatchMaxSize                 int
	ActiveWorkerHeartBeatTimeout time.Duration
	SchedulerAddr                string
	Processor                    Processor

	// Certs enables mTLS from every worker to the scheduler when non-nil.
	Certs *tls.Config
}

func NewWorkerTestHarness(t *testing.T, n int, opt workerTestOptions) *WorkerTestHarness {
	workers := make([]*Worker, n)
	for id := range n {
		worker, err := NewWorker(WorkerOpts{
			ID:                           fmt.Sprintf("%d", id),
			WorkerHeartbeatInterval:      opt.WorkerHeartbeatInterval,
			BatchTask:                    opt.BatchTask,
			BatchTaskTimeout:             opt.BatchTaskTimeout,
			BatchMaxSize:                 opt.BatchMaxSize,
			ActiveWorkerHeartBeatTimeout: opt.ActiveWorkerHeartBeatTimeout,
			SchedulerAddr:                opt.SchedulerAddr,
			Processor:                    opt.Processor,
			Certs:                        opt.Certs,
		})
		if err != nil {
			t.Fatal(err)
		}

		workers[id] = worker
	}

	for _, w := range workers {
		if err := w.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	return &WorkerTestHarness{
		workers: workers,
		n:       n,
		t:       t,
	}
}

// CompareActiveTasks waits up to timeout for every task in ids to have been
// active on a worker, and fails if a task is ever active on two workers at
// once. The dispatcher polls the store on a fixed interval, so when a task
// reaches a worker depends on where that interval was when the task was added;
// a single check at a fixed time is flaky.
func (wth *WorkerTestHarness) CompareActiveTasks(ids []string, timeout time.Duration) {
	wth.t.Helper()

	seen := make(map[string]struct{})
	deadline := time.Now().Add(timeout)
	for {
		activeNow := make(map[string]struct{})
		for _, w := range wth.workers {
			for _, t := range w.activeTasksSlice() {
				if _, ok := activeNow[t]; ok {
					wth.t.Fatalf("Duplicate task found: %s", t)
				}
				activeNow[t] = struct{}{}
				seen[t] = struct{}{}
			}
		}

		var missing []string
		for _, id := range ids {
			if _, ok := seen[id]; !ok {
				missing = append(missing, id)
			}
		}
		if len(missing) == 0 {
			return
		}

		if time.Now().After(deadline) {
			wth.t.Fatalf("Tasks not active after %v: %v", timeout, missing)
		}
		sleepMs(50)
	}
}

func (wth *WorkerTestHarness) Stop(id string) {
	for _, w := range wth.workers {
		if w.ID == id {
			w.Close()
		}
	}
}

func (wth *WorkerTestHarness) Shutdown() {
	for _, w := range wth.workers {
		w.Close()
	}
}

type SlowProcessor struct {
	close chan struct{}
}

func (p *SlowProcessor) Process(ctx context.Context, task *domain.Task) error {
	log.Println("Sleeping for 2seconds")
	ticker := time.NewTicker(2 * time.Second)
	for {
		select {
		case <-ticker.C:
			return nil
		case <-p.close:
			return nil
		}
	}
}

func (p *SlowProcessor) Close() {
	close(p.close)
}

// requireCerts skips the test when the PKI from `make gencert` is missing.
func requireCerts(t *testing.T) {
	t.Helper()

	for _, f := range []string{
		config.CAFile,
		config.ServerCertFile,
		config.ServerKeyFile,
		config.ClientCertFile,
		config.ClientKeyFile,
	} {
		if _, err := os.Stat(f); err != nil {
			t.Skipf("Missing %s, run `make gencert`: %v", f, err)
		}
	}
}

// schedulerTLS loads the scheduler's mTLS config from the existing PKI.
func schedulerTLS(t *testing.T) *tls.Config {
	t.Helper()
	requireCerts(t)

	tlsConf, err := config.SetupTLSConfig(config.TLSConfig{
		CertFile: config.ServerCertFile,
		KeyFile:  config.ServerKeyFile,
		CAFile:   config.CAFile,
		Server:   true,
	})
	if err != nil {
		t.Fatalf("Failed to set up scheduler TLS config: %v", err)
	}
	return tlsConf
}

// workerTLS loads the worker's mTLS config from the existing PKI.
func workerTLS(t *testing.T) *tls.Config {
	t.Helper()
	requireCerts(t)

	tlsConf, err := config.SetupTLSConfig(config.TLSConfig{
		CertFile: config.ClientCertFile,
		KeyFile:  config.ClientKeyFile,
		CAFile:   config.CAFile,
	})
	if err != nil {
		t.Fatalf("Failed to set up worker TLS config: %v", err)
	}
	return tlsConf
}

// foreignCredentials returns a self-signed client certificate that the Augusta
// CA never issued, and a pool trusting only that certificate.
func foreignCredentials(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), crand.Reader)
	if err != nil {
		t.Fatalf("Failed to generate foreign key: %v", err)
	}

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "foreign-worker"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(crand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("Failed to create foreign certificate: %v", err)
	}

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("Failed to parse foreign certificate: %v", err)
	}

	pool := x509.NewCertPool()
	pool.AddCert(cert)

	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}

// loopbackAddr turns a listener address such as "[::]:50052" into
// "127.0.0.1:50052", which the server certificate covers.
func loopbackAddr(t *testing.T, addr string) string {
	t.Helper()

	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("Failed to parse address %q: %v", addr, err)
	}
	return net.JoinHostPort("127.0.0.1", port)
}

// startSecureScheduler starts a single mTLS scheduler on store and returns its
// harness and an address covered by its certificate. The caller must stop the
// harness.
func startSecureScheduler(t *testing.T, store interface {
	internal.StorageEngine
	internal.LeaseStorage
}) (*TestHarness, string) {
	t.Helper()

	h := NewTestHarness(t, 1, testHarnessOptions{
		StorageEngine: store,
		LeaseStore:    store,
		Certs:         schedulerTLS(t),
	})

	leaderID := h.CheckLeader()
	_, addr := h.Report(leaderID)
	return h, loopbackAddr(t, addr)
}
