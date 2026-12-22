package domain

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	pb "github.com/knightfall22/augusta/internal/api/v1"
	"github.com/knightfall22/augusta/utils"
	"github.com/sosodev/duration"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type Status string

const (
	Pending  Status = "pending"
	Queued   Status = "queued"
	Running  Status = "running"
	Failed   Status = "failed"
	Finished Status = "finished"
)

type Task struct {
	// ID is the unique identifier of the task. Uses UUID
	ID string

	// Name is the name of the task
	Name string

	// TaskType is the type of the task
	TaskType string

	// Command is the command to be executed. The scheduler is agnostic to the type of command.
	// Command should work in conjuction with the task type. Its up to the worker to determine how to execute the command
	Command []byte

	// Disabled is a boolean indicating whether the task is disabled
	Disabled bool

	// Retries is the number of times the task should be retried
	Retries int

	// CurrentRetries is the number of times the task has been retried in a session
	CurrentRetries int

	// Epsilon is the time interval after which the task should be retried.
	Epsilon string

	// LastSuccess is the time at which the task was last successful
	LastSuccess time.Time

	// LastError is the time at which the task was last failed
	LastError time.Time

	Reoccurrence int

	//Schedule is the time interval at which the task should be run. Use ISO8601 interval format.
	// Example:
	// "PT30M" for 30 minutes
	Schedule string

	//NextRunAt is the time at which the task should be run
	NextRunAt time.Time

	//LastRunAt is the time at which the task was last run
	LastRunAt time.Time

	Status Status

	TraceMetadata propagation.MapCarrier

	parentTrace propagation.MapCarrier
}

func (t *Task) WithParentTrace(ctx context.Context) {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	t.parentTrace = carrier
}

func (t *Task) ExtractParentTrace() context.Context {
	carrier := propagation.MapCarrier(t.parentTrace)
	return otel.GetTextMapPropagator().Extract(context.Background(), carrier)
}

type AddTask struct {
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	TaskType string          `json:"task_type"`
	Command  json.RawMessage `json:"command"`
	Disabled bool            `json:"disabled"`
	Retries  int             `json:"retries"`
	Epsilon  string          `json:"epsilon"`

	Schedule string `json:"schedule"`

	//Reoccurrence is the number of times the task should be run.
	//If set to 0, the task will run only once, otherwise it will run the specified number of times.
	//If set to -1, the task will run indefinitely
	Reoccurrence int `json:"reoccurrence"`
}

func (t *AddTask) Validate() error {
	if t.Name == "" {
		return errors.New("name is required")
	}
	if t.TaskType == "" {
		return errors.New("task type is required")
	}
	if t.Command == nil {
		return errors.New("command is required")
	}

	//If the schedule is not empty, validate it.
	//An empty schedule means the task to ran immediately and only once
	//Used with Reoccurence to run the task on a schedule
	if t.Schedule != "" {
		_, err := duration.Parse(t.Schedule)
		if err != nil {
			return utils.ErrInvalidISOInput
		}
	}
	return nil
}

func SerializeTasksToProtobuf(tasks []*Task) []*pb.Task {
	pbTasks := make([]*pb.Task, len(tasks))
	for i, task := range tasks {
		pbTasks[i] = SerializeToProtobuf(task)
	}
	return pbTasks
}

func SerializeToProtobuf(task *Task) *pb.Task {
	return &pb.Task{
		Id:                  task.ID,
		Name:                task.Name,
		TaskType:            task.TaskType,
		Command:             task.Command,
		Disabled:            task.Disabled,
		Retries:             int32(task.Retries),
		CurrentRetries:      int32(task.CurrentRetries),
		Reoccurrence:        int64(task.Reoccurrence),
		Epsilon:             task.Epsilon,
		LastSuccess:         task.LastSuccess.UTC().UnixMilli(),
		LastError:           task.LastError.UTC().UnixMilli(),
		Schedule:            task.Schedule,
		Status:              string(task.Status),
		NextRunAt:           task.NextRunAt.UTC().UnixMilli(),
		LastRunAt:           task.LastRunAt.UTC().UnixMilli(),
		TraceMetadata:       map[string]string(task.TraceMetadata),
		ParentTraceMetadata: map[string]string(task.parentTrace),
		DispatchTime:        time.Now().UTC().UnixMilli(),
	}
}

func DeserializeFromProtobuf(task *pb.Task) *Task {
	return &Task{
		ID:             task.Id,
		Name:           task.Name,
		TaskType:       task.TaskType,
		Command:        task.Command,
		Disabled:       task.Disabled,
		Retries:        int(task.Retries),
		CurrentRetries: int(task.CurrentRetries),
		Epsilon:        task.Epsilon,
		LastSuccess:    time.UnixMilli(task.LastSuccess).UTC(),
		LastError:      time.UnixMilli(task.LastError).UTC(),
		Schedule:       task.Schedule,
		Status:         Status(task.Status),
		NextRunAt:      time.UnixMilli(task.NextRunAt).UTC(),
		LastRunAt:      time.UnixMilli(task.LastRunAt).UTC(),
		Reoccurrence:   int(task.Reoccurrence),
		TraceMetadata:  propagation.MapCarrier(task.TraceMetadata),
		parentTrace:    propagation.MapCarrier(task.ParentTraceMetadata),
	}
}

type TaskStat struct {
	//ID is the id of the session
	ID string

	//ID is the id of the task that was ran
	TaskID string

	//Status is the status of the task run session
	Status Status

	//OutputMessage is the output message of the task run session
	OutputMessage string

	//LastRunAt is the time at which the task run session was completed
	LastRunAt time.Time

	//Id of the worker that ran the task
	WorkerID string
}

type TaskListResponse struct {
	ID        string `json:"id" bson:"id"`
	Name      string `json:"name" bson:"name"`
	TaskType  string `json:"task_type" bson:"task_type"`
	Status    Status `json:"status" bson:"status"`
	RunsCount int64  `json:"runs_count" bson:"runs_count"`
	Disabled  bool   `json:"disabled" bson:"disabled"`
}
