package storage

import (
	"context"
	"errors"
	"log"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/knightfall22/augusta/internal"
	pb "github.com/knightfall22/augusta/internal/api/v1"
	"github.com/knightfall22/augusta/internal/domain"
	"github.com/knightfall22/augusta/utils"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var (
	mongoURI string
	dbname   = "augusta-test"
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	mongoDBContainer, err := mongodb.Run(context.Background(), "mongo:9",
		mongodb.WithReplicaSet("rs0"),
		// Same workaround as the root package's TestMain: mongo:9 sets
		// HOME=/data/db, so the module's rs.initiate mongosh exec writes lock
		// files into /data/db while the entrypoint is still chowning it, which
		// crashes the container. Keep mongosh state out of the data dir.
		testcontainers.WithEnv(map[string]string{"HOME": "/tmp"}),
	)

	if err != nil {
		log.Fatalf("cannot start mongoDB container %v", err)
	}

	uri, err := mongoDBContainer.ConnectionString(ctx)
	if err != nil {
		log.Fatalf("cannot get connection string %v", err)
	}

	mongoURI = uri + "&directConnection=true"
	code := m.Run()
	_ = mongoDBContainer.Terminate(ctx)
	os.Exit(code)
}

func newMongoStore(t *testing.T) *MongoStore {
	t.Helper()

	mdb, err := NewMongoStore(dbname, mongoURI, nil, nil)
	if err != nil {
		t.Fatalf("cannot open db %v", err)
	}

	t.Cleanup(func() {
		if err := mdb.Flush(context.Background()); err != nil {
			t.Logf("cannot cleanup mongo store %v", err)
		}
	})

	return mdb
}

func TestAddAndGetTask(t *testing.T) {
	store := newMongoStore(t)
	ctx := context.Background()

	id := uuid.New()

	err := store.AddTask(ctx, &domain.Task{
		ID:           id.String(),
		Name:         "Task1",
		TaskType:     "headroom_calculator",
		Command:      []byte{101, 202, 40, 50},
		Retries:      2,
		Reoccurrence: 5,
		Schedule:     "PT30M",
	})

	if err != nil {
		t.Fatalf("failed to store task expected nil but got(%v)", err)
	}

	testcases := []struct {
		name    string
		request string
		failure bool
		want    error
	}{
		{
			name:    "Get added task",
			request: id.String(),
			failure: false,
			want:    nil,
		},
		{
			name:    "fail to get task",
			failure: true,
			want:    utils.ErrNoTaskFound,
		},
	}

	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			_, err := store.GetTask(ctx, tt.request)
			if err != nil {
				if !tt.failure && !errors.Is(err, tt.want) {
					t.Fatalf("test failed wanted(%v) but got(%v)", tt.want, err)
				}
			}
		})
	}

}

func TestGetPendingTask(t *testing.T) {
	opts := taskGenOptions{
		TaskType:     "run_testing",
		Schedule:     "PT2S",
		Epsilon:      "PT6S",
		Retries:      2,
		Reoccurrence: 4,
		Command:      []byte{200, 42, 44, 50},
		N:            5,
		Outliers:     2,
	}
	tsks := generateDummyTasks(opts)

	for _, t := range tsks {
		log.Printf("LOOK AT ME!!!!!!! %+v", t)
	}

	ctx := context.Background()
	store := newMongoStore(t)

	for _, tsk := range tsks {
		if err := store.AddTask(ctx, tsk); err != nil {
			t.Fatalf("failed to store task expected nil but got(%v)", err)
		}
	}

	tsks, err := store.GetPendingTasks(ctx)
	if err != nil {
		t.Fatalf("failed to get pending tasks expected nil but got(%v)", err)
	}

	pendingCount := uint(opts.N - opts.Outliers)
	if len(tsks) != int(pendingCount) {
		t.Fatalf("failed to get accurate numbers of pending tasks expected <%d> but got(%d)", pendingCount, len(tsks))
	}
}

func TestResetExpiredTasks(t *testing.T) {
	ctx := context.Background()
	store := newMongoStore(t)

	testcases := []struct {
		name     string
		request  taskGenOptions
		expected struct {
			status   domain.Status
			retries  int
			disabled bool
		}
	}{
		{
			name: "rechedule failed task with multiple retries",
			request: taskGenOptions{
				N:                 1,
				TaskType:          "test",
				Schedule:          "PT2S",
				Reoccurrence:      2,
				Retries:           3,
				VisibilityTimeout: time.Now().Add(-20 * time.Second),
				Status:            domain.Queued,
			},
			expected: struct {
				status   domain.Status
				retries  int
				disabled bool
			}{
				status:   domain.Pending,
				retries:  2,
				disabled: false,
			},
		},
		{
			name: "task failed completely",
			request: taskGenOptions{
				N:                 1,
				TaskType:          "test",
				Schedule:          "PT2S",
				Reoccurrence:      2,
				Retries:           0,
				VisibilityTimeout: time.Now().Add(-20 * time.Second),
				Status:            domain.Queued,
			},
			expected: struct {
				status   domain.Status
				retries  int
				disabled bool
			}{
				status:   domain.Failed,
				retries:  0,
				disabled: true,
			},
		},
	}

	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			ids := seedTask(t, tt.request, store)

			if err := store.GetLeaseExpiredTasks(ctx); err != nil {
				t.Fatalf("cannot not get expired tasks %v", err)
			}

			for _, id := range ids {
				tsk, err := store.GetTask(ctx, id)
				if err != nil {
					t.Fatalf("task not found %v", err)
				}

				if tsk.Status != tt.expected.status {
					t.Fatalf("expected %v, got %v", tt.expected.status, tsk.Status)
				}

				if (tsk.Retries - tsk.CurrentRetries) != tt.expected.retries {
					t.Fatalf("expected %v, got %v", tt.expected.retries, (tsk.Retries - tsk.CurrentRetries))
				}

				if tsk.Disabled != tt.expected.disabled {
					t.Fatalf("expected %v, got %v", tt.expected.disabled, tsk.Disabled)
				}

				diff := tsk.LastError.Sub(time.Now().UTC())
				acceptableMargin := 5 * time.Second
				if diff < -acceptableMargin || diff > acceptableMargin {
					t.Fatalf("expected last error to be no less or greater than 5 seconds")
				}
			}
		})
	}
}

type taskGenOptions struct {
	TaskType          string
	N                 int
	Schedule          string
	Epsilon           string
	Retries           int
	Reoccurrence      int
	Command           []byte
	Status            domain.Status
	VisibilityTimeout time.Time
	Outliers          int
}

func generateDummyTasks(opts taskGenOptions) []*domain.Task {
	tasks := make([]*domain.Task, opts.N)
	for i := range tasks {
		tasks[i] = &domain.Task{
			ID:           uuid.New().String(),
			TaskType:     opts.TaskType,
			Schedule:     opts.Schedule,
			Epsilon:      opts.Epsilon,
			Retries:      opts.Retries,
			Reoccurrence: opts.Reoccurrence,
			Command:      opts.Command,
			NextRunAt:    time.Now().UTC().Add(8 * time.Second),
		}
	}

	if opts.Outliers > opts.N {
		opts.Outliers = opts.N
	}

	for i := range opts.Outliers {
		tasks[i].NextRunAt = time.Now().Add(14 * time.Minute)
	}

	return tasks
}

func seedTask(t *testing.T, opts taskGenOptions, store *MongoStore) []string {
	ctx := context.Background()
	tsks := generateDummyTasks(opts)

	ids := make([]string, len(tsks))
	for i, tsk := range tsks {
		taskDto := tasks{}
		taskDto.fromDomain(tsk)
		taskDto.VisibilityTimeout = opts.VisibilityTimeout
		taskDto.Status = opts.Status

		ids[i] = taskDto.ID

		if _, err := store.tasks.InsertOne(ctx, taskDto); err != nil {
			t.Fatalf("failed to seed tasks %v", err)
		}
	}

	return ids
}

func TestExtendTaskLease(t *testing.T) {
	ctx := context.Background()
	store := newMongoStore(t)

	now := time.Now().UTC()

	testcases := []struct {
		name     string
		request  taskGenOptions
		extended bool
	}{
		{
			name: "queued task starts running on the worker's first extension",
			request: taskGenOptions{
				N:                 3,
				TaskType:          "test",
				Schedule:          "PT2S",
				Retries:           2,
				Status:            domain.Queued,
				VisibilityTimeout: now.Add(5 * time.Second),
			},
			extended: true,
		},
		{
			name: "running task gets its lease extended",
			request: taskGenOptions{
				N:                 3,
				TaskType:          "test",
				Schedule:          "PT2S",
				Retries:           2,
				Status:            domain.Running,
				VisibilityTimeout: now.Add(5 * time.Second),
			},
			extended: true,
		},
		{
			name: "running task whose lease lapsed before reconciliation is extended",
			request: taskGenOptions{
				N:                 3,
				TaskType:          "test",
				Schedule:          "PT2S",
				Retries:           2,
				Status:            domain.Running,
				VisibilityTimeout: now.Add(-2 * time.Second),
			},
			extended: true,
		},
		{
			name: "pending task waiting for a retry is not claimed",
			request: taskGenOptions{
				N:                 3,
				TaskType:          "test",
				Schedule:          "PT2S",
				Retries:           2,
				Status:            domain.Pending,
				VisibilityTimeout: time.Time{},
			},
			extended: false,
		},
		{
			name: "finished task is not resurrected",
			request: taskGenOptions{
				N:                 3,
				TaskType:          "test",
				Schedule:          "PT2S",
				Retries:           2,
				Status:            domain.Finished,
				VisibilityTimeout: time.Time{},
			},
			extended: false,
		},
		{
			name: "failed task is not resurrected",
			request: taskGenOptions{
				N:                 3,
				TaskType:          "test",
				Schedule:          "PT2S",
				Retries:           2,
				Status:            domain.Failed,
				VisibilityTimeout: time.Time{},
			},
			extended: false,
		},
	}

	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			ids := seedTask(t, tt.request, store)

			// Keep seeded tasks out of GetPendingTasks / GetLeaseExpiredTasks in other tests.
			t.Cleanup(func() {
				if _, err := store.tasks.DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": ids}}); err != nil {
					t.Logf("failed to clean up tasks %v", err)
				}
			})

			// The worker holds the first two tasks; the last one is not
			// in the request and must never change.
			held := ids[:2]

			before := time.Now().UTC()
			if err := store.ExtendTaskLease(ctx, held); err != nil {
				t.Fatalf("failed to extend task lease expected nil but got(%v)", err)
			}
			after := time.Now().UTC()

			for i, id := range ids {
				// Read the raw document: domain.Task does not carry visibility_timeout.
				var doc tasks
				if err := store.tasks.FindOne(ctx, bson.M{"_id": id}).Decode(&doc); err != nil {
					t.Fatalf("task not found %v", err)
				}

				if tt.extended && i < len(held) {
					if doc.Status != domain.Running {
						t.Fatalf("expected status %v, got %v", domain.Running, doc.Status)
					}

					// visibility_timeout must be now + DefaultWorkerLeaseDuration,
					// where "now" is some moment during the call.
					earliest := before.Add(internal.DefaultWorkerLeaseDuration).Add(-time.Millisecond)
					latest := after.Add(internal.DefaultWorkerLeaseDuration)
					if doc.VisibilityTimeout.Before(earliest) || doc.VisibilityTimeout.After(latest) {
						t.Fatalf("expected visibility_timeout between %v and %v, got %v", earliest, latest, doc.VisibilityTimeout)
					}
					continue
				}

				if doc.Status != tt.request.Status {
					t.Fatalf("expected status to stay %v, got %v", tt.request.Status, doc.Status)
				}

				if doc.VisibilityTimeout.Sub(tt.request.VisibilityTimeout).Abs() > time.Millisecond {
					t.Fatalf("expected visibility_timeout to stay %v, got %v", tt.request.VisibilityTimeout, doc.VisibilityTimeout)
				}
			}
		})
	}

	t.Run("no task ids is a no-op", func(t *testing.T) {
		if err := store.ExtendTaskLease(ctx, nil); err != nil {
			t.Fatalf("failed to extend task lease expected nil but got(%v)", err)
		}
	})

	t.Run("unknown task id is a no-op", func(t *testing.T) {
		if err := store.ExtendTaskLease(ctx, []string{uuid.New().String()}); err != nil {
			t.Fatalf("failed to extend task lease expected nil but got(%v)", err)
		}
	})
}

func TestEnableTask(t *testing.T) {
	ctx := context.Background()
	store := newMongoStore(t)

	testcases := []struct {
		name     string
		schedule string
		interval time.Duration // what the schedule should resolve to
		failure  bool
	}{
		{
			name:     "re-enabled task runs one schedule interval from now",
			schedule: "PT30M",
			interval: 30 * time.Minute,
		},
		{
			name:     "daily schedule pushes next_run_at a day ahead",
			schedule: "P1D",
			interval: 24 * time.Hour,
		},
		{
			// The seeded next_run_at is now+8s, so a 2s schedule must move it
			// earlier: next_run_at is recomputed from now, not added to the old value.
			name:     "short schedule brings next_run_at forward",
			schedule: "PT2S",
			interval: 2 * time.Second,
		},
		{
			name:     "invalid schedule leaves the task disabled",
			schedule: "every 5 minutes",
			failure:  true,
		},
	}

	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			id := seedTask(t, taskGenOptions{
				N:        1,
				TaskType: "test",
				Schedule: tt.schedule,
				Retries:  2,
				Status:   domain.Pending,
			}, store)[0]

			// Keep the seeded task out of GetPendingTasks / GetLeaseExpiredTasks in other tests.
			t.Cleanup(func() {
				if err := store.DeleteTask(context.Background(), id); err != nil {
					t.Logf("failed to clean up task %v", err)
				}
			})

			if err := store.DisableTask(ctx, id); err != nil {
				t.Fatalf("failed to disable task expected nil but got(%v)", err)
			}

			prev, err := store.GetTask(ctx, id)
			if err != nil {
				t.Fatalf("task not found %v", err)
			}

			before := time.Now().UTC()
			err = store.EnableTask(ctx, id)
			after := time.Now().UTC()

			if tt.failure && err == nil {
				t.Fatalf("expected enabling a task with schedule %q to fail but got nil", tt.schedule)
			}
			if !tt.failure && err != nil {
				t.Fatalf("failed to enable task expected nil but got(%v)", err)
			}

			tsk, err := store.GetTask(ctx, id)
			if err != nil {
				t.Fatalf("task not found %v", err)
			}

			if tt.failure {
				if !tsk.Disabled {
					t.Fatalf("expected task to stay disabled")
				}

				if tsk.NextRunAt.Sub(prev.NextRunAt).Abs() > time.Millisecond {
					t.Fatalf("expected next_run_at to stay %v, got %v", prev.NextRunAt, tsk.NextRunAt)
				}
				return
			}

			if tsk.Disabled {
				t.Fatalf("expected task to be enabled")
			}

			if tsk.NextRunAt.Sub(prev.NextRunAt).Abs() <= time.Millisecond {
				t.Fatalf("expected next_run_at to change from %v but it stayed the same", prev.NextRunAt)
			}

			// next_run_at must be now + schedule, where "now" is some moment during the call.
			earliest := before.Add(tt.interval).Add(-time.Millisecond)
			latest := after.Add(tt.interval)
			if tsk.NextRunAt.Before(earliest) || tsk.NextRunAt.After(latest) {
				t.Fatalf("expected next_run_at between %v and %v, got %v (previously %v)", earliest, latest, tsk.NextRunAt, prev.NextRunAt)
			}
		})
	}

	t.Run("unknown task returns ErrNoTaskFound", func(t *testing.T) {
		err := store.EnableTask(ctx, uuid.New().String())
		if !errors.Is(err, utils.ErrNoTaskFound) {
			t.Fatalf("expected %v, got %v", utils.ErrNoTaskFound, err)
		}
	})
}

func TestDisableTask(t *testing.T) {
	ctx := context.Background()
	store := newMongoStore(t)

	testcases := []struct {
		name            string
		request         taskGenOptions
		alreadyDisabled bool
	}{
		{
			name: "pending task is disabled",
			request: taskGenOptions{
				N:        1,
				TaskType: "test",
				Schedule: "PT2S",
				Retries:  2,
				Status:   domain.Pending,
			},
		},
		{
			name: "running task is disabled without touching its status or lease",
			request: taskGenOptions{
				N:                 1,
				TaskType:          "test",
				Schedule:          "PT2S",
				Retries:           2,
				Status:            domain.Running,
				VisibilityTimeout: time.Now().UTC().Add(30 * time.Second),
			},
		},
		{
			name: "disabling an already disabled task is a no-op",
			request: taskGenOptions{
				N:        1,
				TaskType: "test",
				Schedule: "PT2S",
				Retries:  2,
				Status:   domain.Pending,
			},
			alreadyDisabled: true,
		},
	}

	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			id := seedTask(t, tt.request, store)[0]

			t.Cleanup(func() {
				if err := store.DeleteTask(context.Background(), id); err != nil {
					t.Logf("failed to clean up task %v", err)
				}
			})

			if tt.alreadyDisabled {
				if err := store.DisableTask(ctx, id); err != nil {
					t.Fatalf("failed to disable task expected nil but got(%v)", err)
				}
			}

			// Read raw documents: domain.Task does not carry visibility_timeout.
			var prev tasks
			if err := store.tasks.FindOne(ctx, bson.M{"_id": id}).Decode(&prev); err != nil {
				t.Fatalf("task not found %v", err)
			}

			if err := store.DisableTask(ctx, id); err != nil {
				t.Fatalf("failed to disable task expected nil but got(%v)", err)
			}

			var doc tasks
			if err := store.tasks.FindOne(ctx, bson.M{"_id": id}).Decode(&doc); err != nil {
				t.Fatalf("task not found %v", err)
			}

			if !doc.Disabled {
				t.Fatalf("expected task to be disabled")
			}

			if doc.Status != prev.Status {
				t.Fatalf("expected status to stay %v, got %v", prev.Status, doc.Status)
			}

			if doc.NextRunAt.Sub(prev.NextRunAt).Abs() > time.Millisecond {
				t.Fatalf("expected next_run_at to stay %v, got %v", prev.NextRunAt, doc.NextRunAt)
			}

			if doc.VisibilityTimeout.Sub(prev.VisibilityTimeout).Abs() > time.Millisecond {
				t.Fatalf("expected visibility_timeout to stay %v, got %v", prev.VisibilityTimeout, doc.VisibilityTimeout)
			}

			// The seeded next_run_at is now+8s, inside GetPendingTasks' window,
			// so only the disabled flag keeps the task from being dispatched.
			pending, err := store.GetPendingTasks(ctx)
			if err != nil {
				t.Fatalf("failed to get pending tasks expected nil but got(%v)", err)
			}

			for _, tsk := range pending {
				if tsk.ID == id {
					t.Fatalf("expected disabled task %s not to be dispatched", id)
				}
			}
		})
	}

}

func TestProcessBatchTaskResult(t *testing.T) {
	ctx := context.Background()
	store := newMongoStore(t)

	opts := taskGenOptions{
		N:                 1,
		TaskType:          "test",
		Schedule:          "PT30M",
		Epsilon:           "PT6S",
		Retries:           2,
		Reoccurrence:      -1,
		Status:            domain.Running,
		VisibilityTimeout: time.Now().UTC().Add(30 * time.Second),
	}

	lastOccurrence := opts
	lastOccurrence.Reoccurrence = 0

	testcases := []struct {
		name    string
		tasks   []taskGenOptions // one task is seeded per entry
		results []pb.Status      // result reported for each seeded task, in order
		want    []domain.Status  // status of each seeded task after the batch
	}{
		{
			name:    "every result in the batch is applied",
			tasks:   []taskGenOptions{opts, lastOccurrence, opts},
			results: []pb.Status{pb.Status_OK, pb.Status_OK, pb.Status_ERROR},
			want:    []domain.Status{domain.Pending, domain.Finished, domain.Pending},
		},
	}

	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			ids := make([]string, len(tt.tasks))
			for i, opts := range tt.tasks {
				ids[i] = seedTask(t, opts, store)[0]
			}

			// Keep seeded tasks out of GetPendingTasks / GetLeaseExpiredTasks in other tests.
			t.Cleanup(func() {
				if _, err := store.tasks.DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": ids}}); err != nil {
					t.Logf("failed to clean up tasks %v", err)
				}
			})

			results := make([]*pb.TaskResult, 0, len(ids))
			for i, id := range ids {
				results = append(results, &pb.TaskResult{
					TaskId:   id,
					Status:   tt.results[i],
					WorkerId: "worker-1",
				})
			}

			if err := store.ProcessBatchTaskResult(ctx, results); err != nil {
				t.Fatalf("failed to process batch expected nil but got(%v)", err)
			}

			for i, id := range ids {
				tsk, err := store.GetTask(ctx, id)
				if err != nil {
					t.Fatalf("task not found %v", err)
				}

				if tsk.Status != tt.want[i] {
					t.Fatalf("task %d: expected status %v, got %v", i, tt.want[i], tsk.Status)
				}

				count, err := store.CountTaskStats(ctx, id)
				if err != nil {
					t.Fatalf("failed to count task stats expected nil but got(%v)", err)
				}

				if count != 1 {
					t.Fatalf("task %d: expected 1 task stat, got %d", i, count)
				}
			}
		})
	}
}
