package augusta

import (
	"context"
	"crypto/tls"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/google/uuid"
	"github.com/knightfall22/augusta/config"
	"github.com/knightfall22/augusta/internal/domain"
	"github.com/sosodev/duration"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWorkerInitialization(t *testing.T) {
	store := newMongoStore(t)
	h := NewTestHarness(t, 3, testHarnessOptions{StorageEngine: store, LeaseStore: store})
	defer h.Stop()

	leaderID := h.CheckLeader()

	_, addr := h.Report(leaderID)

	w, err := NewWorker(WorkerOpts{
		ID:            uuid.New().String(),
		Tags:          []string{"tag1", "tag2"},
		SchedulerAddr: addr,
	})

	if err != nil {
		t.Fatal(err)
	}

	w.Close()

}

func TestWorkerDoneWhenLeaderStops(t *testing.T) {
	store := newMongoStore(t)
	h := NewTestHarness(t, 3, testHarnessOptions{StorageEngine: store, LeaseStore: store})
	defer h.Stop()

	leaderID := h.CheckLeader()
	_, addr := h.Report(leaderID)

	wth := NewWorkerTestHarness(t, 1, workerTestOptions{
		SchedulerAddr:           addr,
		Processor:               &SlowProcessor{close: make(chan struct{})},
		WorkerHeartbeatInterval: 100 * time.Millisecond,
	})
	defer wth.Shutdown()
	w := wth.workers[0]

	select {
	case <-w.Done():
		t.Fatal("Done closed while the leader was still up")
	case <-time.After(500 * time.Millisecond):
	}

	h.StopScheduler(leaderID)

	select {
	case <-w.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Done not closed after the leader stopped")
	}
}

func TestActiveTasks(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()
	store := newMongoStore(t)
	h := NewTestHarness(t, 3, testHarnessOptions{StorageEngine: store, LeaseStore: store})
	defer h.Stop()

	leaderID := h.CheckLeader()

	_, addr := h.Report(leaderID)

	slowProcessor := &SlowProcessor{
		close: make(chan struct{}),
	}
	wth := NewWorkerTestHarness(t, 3, workerTestOptions{
		ActiveWorkerHeartBeatTimeout: 1 * time.Second,
		Processor:                    slowProcessor,
		SchedulerAddr:                addr,
		WorkerHeartbeatInterval:      1 * time.Second,
	})
	defer wth.Shutdown()

	tasks := generateDummyTasks(TaskGenOptions{
		N:            5,
		TaskType:     "test",
		Schedule:     "PT2S",
		Reoccurrence: 2,
	})

	ids := h.AddTask(tasks)

	// Tasks are due in 2s, but the dispatcher only picks them up on its next
	// poll, up to DispatcherTimeout (5s) later.
	wth.CompareActiveTasks(ids, 10*time.Second)

	slowProcessor.Close()
	sleepMs(1000)
	wth.CompareActiveTasks([]string{}, 0)
}

type ChannelMockProcessor struct {
	tasks chan *domain.Task
	close chan struct{}
}

func (p *ChannelMockProcessor) Process(ctx context.Context, task *domain.Task) error {
	select {
	case p.tasks <- task:
	case <-p.close:
	}
	return nil
}

func (p *ChannelMockProcessor) Close() {
	close(p.close)
}

func TestTaskReoccurrence(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	store := newMongoStore(t)
	h := NewTestHarness(t, 3, testHarnessOptions{StorageEngine: store, LeaseStore: store})
	defer h.Stop()

	leaderID := h.CheckLeader()
	_, addr := h.Report(leaderID)

	mockProcessor := &ChannelMockProcessor{
		tasks: make(chan *domain.Task, 10),
		close: make(chan struct{}),
	}

	wth := NewWorkerTestHarness(t, 1, workerTestOptions{
		ActiveWorkerHeartBeatTimeout: 1 * time.Second,
		Processor:                    mockProcessor,
		SchedulerAddr:                addr,
		WorkerHeartbeatInterval:      1 * time.Second,
	})
	defer wth.Shutdown()

	tasks := generateDummyTasks(TaskGenOptions{
		N:            1,
		TaskType:     "recurring_test",
		Schedule:     "PT2S",
		Reoccurrence: 5,
	})

	// Add the task
	h.AddTask(tasks)

	// Since PT2S is used, NextRunAt is updated by adding 2 seconds to the previous run time.
	// We will track the expected NextRunAt for each iteration.

	scheduleDur, err := duration.Parse("PT4S")
	if err != nil {
		t.Fatalf("Failed to parse duration: %v", err)
	}
	dur := scheduleDur.ToTimeDuration()

	iterations := 3
	var previousNextRun time.Time

	for i := range iterations {
		timeout := 10 * time.Second
		if i == 0 {
			timeout = 25 * time.Second
		}

		select {
		case task := <-mockProcessor.tasks:
			task.NextRunAt = task.NextRunAt.UTC()
			t.Logf("Iteration %d received task. NextRunAt: %v", i+1, task.NextRunAt)

			if task.NextRunAt.IsZero() {
				t.Errorf("Iteration %d: expected NextRunAt to be set, got zero time", i+1)
			}

			if i > 0 {
				expectedNextRun := previousNextRun.Add(dur)
				// Allow a small margin of error if they aren't exactly matching, though they should be
				diff := task.NextRunAt.Sub(expectedNextRun)
				acceptableMargin := 5 * time.Second
				if diff < -acceptableMargin || diff > acceptableMargin {
					t.Errorf("Iteration %d: NextRunAt %v deviates from expected %v by %v", i+1, task.NextRunAt, expectedNextRun, diff)
				}
			}
			previousNextRun = task.NextRunAt

		case <-time.After(timeout):
			t.Fatalf("Timeout waiting for task iteration %d", i+1)
		}
	}

	sleepMs(500)

	for _, tsk := range tasks {
		count, err := h.scheduler[0].StorageEngine.CountTaskStats(context.Background(), tsk.ID)
		if err != nil {
			t.Fatalf("Failed to count task stats: %v", err)
		}
		if count != int64(iterations) {
			t.Fatalf("Expected task stats count to be %d, got %d", iterations, count)
		}
	}
	mockProcessor.Close()
}

func TestBatchTaskProcessing(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	store := newMongoStore(t)
	h := NewTestHarness(t, 3, testHarnessOptions{StorageEngine: store, LeaseStore: store})
	defer h.Stop()

	leaderID := h.CheckLeader()
	_, addr := h.Report(leaderID)

	mockProcessor := &ChannelMockProcessor{
		tasks: make(chan *domain.Task, 10),
		close: make(chan struct{}),
	}

	batchSize := 3
	batchTimeout := 2 * time.Second

	wth := NewWorkerTestHarness(t, 1, workerTestOptions{
		ActiveWorkerHeartBeatTimeout: 1 * time.Second,
		Processor:                    mockProcessor,
		SchedulerAddr:                addr,
		WorkerHeartbeatInterval:      1 * time.Second,
		BatchTask:                    true,
		BatchMaxSize:                 batchSize,
		BatchTaskTimeout:             batchTimeout,
	})
	defer wth.Shutdown()

	t.Log("Testing batch flush by Max Size...")

	sizeTasks := generateDummyTasks(TaskGenOptions{
		N:        batchSize,
		TaskType: "batch_size_test",
		Schedule: "PT2S",
	})
	h.AddTask(sizeTasks)

	for i := 0; i < batchSize; i++ {
		select {
		case task := <-mockProcessor.tasks:
			t.Logf("Max Size Scenario: Processed task %s", task.ID)
		case <-time.After(5 * time.Second):
			t.Fatalf("Timeout waiting for batch task %d to be processed", i+1)
		}
	}

	t.Log("Testing batch flush by Timeout...")

	timeoutTasks := generateDummyTasks(TaskGenOptions{
		N:        1,
		TaskType: "batch_timeout_test",
		Schedule: "PT2S",
	})
	h.AddTask(timeoutTasks)

	select {
	case task := <-mockProcessor.tasks:
		t.Logf("Timeout Scenario: Processed task %s", task.ID)
	case <-time.After(batchTimeout + (3 * time.Second)): // generous buffer for scheduler network delay
		t.Fatalf("Timeout waiting for partial batch task to be processed and flushed")
	}

	mockProcessor.Close()
}

func TestSecureWorkerAndScheduler(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	store := newMongoStore(t)
	h := NewTestHarness(t, 3, testHarnessOptions{
		StorageEngine: store,
		LeaseStore:    store,
		Certs:         schedulerTLS(t),
	})
	defer h.Stop()

	leaderID := h.CheckLeader()
	_, addr := h.Report(leaderID)

	mockProcessor := &ChannelMockProcessor{
		tasks: make(chan *domain.Task, 10),
		close: make(chan struct{}),
	}

	wth := NewWorkerTestHarness(t, 1, workerTestOptions{
		ActiveWorkerHeartBeatTimeout: 1 * time.Second,
		Processor:                    mockProcessor,
		SchedulerAddr:                loopbackAddr(t, addr),
		WorkerHeartbeatInterval:      1 * time.Second,
		Certs:                        workerTLS(t),
	})
	defer wth.Shutdown()

	tasks := generateDummyTasks(TaskGenOptions{
		N:        1,
		TaskType: "secure_test",
		Schedule: "PT2S",
	})
	h.AddTask(tasks)

	select {
	case task := <-mockProcessor.tasks:
		if task.ID != tasks[0].ID {
			t.Fatalf("Expected task %s over mTLS, got %s", tasks[0].ID, task.ID)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Timeout waiting for task to be dispatched over mTLS")
	}

	mockProcessor.Close()
}

func TestSecureSchedulerRejectsInsecureWorker(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h, addr := startSecureScheduler(t, newMongoStore(t))
	defer h.Stop()

	tests := []struct {
		name  string
		certs *tls.Config
	}{
		{
			name:  "plaintext connection",
			certs: nil,
		},
		{
			// Trusts the scheduler but presents no client certificate.
			name: "TLS without client certificate",
			certs: func() *tls.Config {
				c, err := config.SetupTLSConfig(config.TLSConfig{
					CAFile: config.CAFile,
				})
				if err != nil {
					t.Fatalf("Failed to set up TLS config: %v", err)
				}
				return c
			}(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expectWorkerRejected(t, addr, tt.certs)
		})
	}
}

func TestSecureSchedulerRejectsForeignWorkerCredentials(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h, addr := startSecureScheduler(t, newMongoStore(t))
	defer h.Stop()

	foreignCert, foreignPool := foreignCredentials(t)

	tests := []struct {
		name  string
		certs *tls.Config
	}{
		{
			// The worker trusts the scheduler, but its own certificate was
			// not issued by the Augusta CA.
			name: "client certificate from unknown CA",
			certs: func() *tls.Config {
				c := workerTLS(t)
				c.Certificates = []tls.Certificate{foreignCert}
				return c
			}(),
		},
		{
			// The worker belongs to a different PKI entirely, so neither side
			// trusts the other.
			name: "entirely foreign credentials",
			certs: &tls.Config{
				Certificates: []tls.Certificate{foreignCert},
				RootCAs:      foreignPool,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expectWorkerRejected(t, addr, tt.certs)
		})
	}
}

// expectWorkerRejected checks that a worker using certs cannot open a session
// with the scheduler at addr.
func expectWorkerRejected(t *testing.T, addr string, certs *tls.Config) {
	t.Helper()

	w, err := NewWorker(WorkerOpts{
		SchedulerAddr: addr,
		Processor:     &SlowProcessor{close: make(chan struct{})},
		Certs:         certs,
	})
	if err != nil {
		t.Fatalf("Failed to create worker: %v", err)
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = w.Start(ctx)
	if err == nil {
		t.Fatal("Expected scheduler to reject worker, but session was established")
	}
	if code := status.Code(err); code != codes.Unavailable {
		t.Fatalf("Expected %s, got %s: %v", codes.Unavailable, code, err)
	}
	t.Logf("Worker rejected as expected: %v", err)
}
