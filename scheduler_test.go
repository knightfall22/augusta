package augusta

import (
	"context"
	"log"
	"os"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/knightfall22/augusta/internal/domain"
	inMemoryStorage "github.com/knightfall22/augusta/internal/storage/inmemory"
	storage "github.com/knightfall22/augusta/internal/storage/mongodb"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
)

var (
	mongoURI string
	dbname   = "augusta-test"
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	mongoDBContainer, err := mongodb.Run(context.Background(), "mongo:9",
		mongodb.WithReplicaSet("rs0"),
	)
	if err != nil {
		log.Fatalf("cannot start mongoDB container %v", err)
	}

	uri, err := mongoDBContainer.ConnectionString(ctx)
	if err != nil {
		log.Printf("cannot get connection string %v", err)
	}

	mongoURI = uri
	code := m.Run()
	_ = mongoDBContainer.Terminate(ctx)
	os.Exit(code)
}

func newMongoStore(t *testing.T) *storage.MongoStore {
	t.Helper()

	mdb, err := storage.NewMongoStore(dbname, mongoURI, nil, nil)
	if err != nil {
		t.Fatalf("cannot open db %v", err)
	}

	t.Cleanup(func() {
		mdb.Flush(context.Background())
	})
	return mdb
}

func TestLeaderLeaseElection(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	store := newMongoStore(t)
	h := NewTestHarness(t, 3, testHarnessOptions{StorageEngine: store, LeaseStore: store})

	h.CheckLeader()

	h.Stop()

}

func TestLeaderLeaseShutdownAndNewLeader(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	store := newMongoStore(t)
	h := NewTestHarness(t, 3, testHarnessOptions{StorageEngine: store, LeaseStore: store})

	leaderID := h.CheckLeader()

	h.StopScheduler(leaderID)

	if state, _ := h.Report(leaderID); state != Dead {
		t.Fatalf("Previous Leader not dead")
	}

	sleepMs(100)
	newLeaderID := h.CheckLeader()

	if newLeaderID == leaderID {
		t.Fatalf("Leader not changed")
	}

	h.Stop()

}

func TestAddTaskToScheduler(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	scheduler, _ := NewScheduler(SchedulerOptions{
		StorageEngine: inMemoryStorage.NewInMemStorage(),
		LeaseStorage:  inMemoryStorage.NewInMemStorage(),
	})

	tests := []struct {
		name string
		task *domain.AddTask
		want time.Time
	}{
		{
			name: "Add task to scheduler with empty schedule",
			task: &domain.AddTask{
				Name:     "test",
				TaskType: "test",
				// Command:  "test",
			},
		},
		{
			name: "Add task to scheduler with schedule",
			task: &domain.AddTask{
				Name:     "test2",
				TaskType: "test",
				// Command:  "test",
				Schedule: "PT30M",
			},
			want: time.Now().UTC().Add(30 * time.Minute),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := scheduler.AddTask(context.Background(), tt.task); err != nil {
				t.Fatalf("Failed to add to schdeduler %v", err)
			}

			if !tt.want.IsZero() {
				task, err := scheduler.StorageEngine.GetTaskByName(context.Background(), tt.task.Name)
				if err != nil {
					t.Fatalf("Failed to get task from scheduler %v", err)
				}

				if task.NextRunAt.Minute() != tt.want.Minute() &&
					task.NextRunAt.Hour() != tt.want.Hour() {
					t.Errorf("NextRunAt = %v, want %v", task.NextRunAt, tt.want)
				}
			}
		})
	}

}
