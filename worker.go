package augusta

import (
	"context"
	"crypto/tls"
	"io"
	"sync"
	"time"

	"github.com/google/uuid"
	pb "github.com/knightfall22/augusta/internal/api/v1"
	"github.com/knightfall22/augusta/internal/domain"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/bridges/otellogrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	logOtel "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type Processor interface {
	Process(ctx context.Context, task *domain.Task) error
}

// Worker represents a single distributed execution node. It connects to the
// Augusta scheduler via a long-lived gRPC bidirectional stream to receive
// tasks, execute them concurrently, and report results or heartbeats.
type Worker struct {
	// ID is the unique identifier for this specific worker instance (usually a UUID).
	// The scheduler uses this to track the worker's session in its internal registry.
	ID string

	// Tags represent the capabilities or labels of this worker (e.g., ["gpu", "high-mem"]).
	// The scheduler's routing algorithm uses these to assign specific tasks to this node.
	Tags []string

	// SchedulerAddr is the network address of the control plane (e.g., "augusta.local:50051").
	// In a production environment, this usually points to an L4 Load Balancer.
	SchedulerAddr string

	// WorkerHeartbeatInterval dictates how often this worker sends a basic "Register"
	// payload to the scheduler. This keeps the worker's TCP session alive in the
	// scheduler's connection registry and prevents the sweeper from evicting it.
	WorkerHeartbeatInterval time.Duration

	// BatchTask is a flag determining if task results should be buffered in memory
	// and sent in chunks (true) or streamed back to the scheduler immediately (false).
	BatchTask bool

	// BatchTaskTimeout is the "Time Trigger" for the batch flusher. If this duration
	// elapses, any pending results in the currentBatch are sent over the network,
	// ensuring low-volume periods don't leave results hanging in memory forever.
	BatchTaskTimeout time.Duration

	// BatchMaxSize is the "Volume Trigger" for the batch flusher. If the currentBatch
	// reaches this exact size, it is immediately flushed to prevent memory bloat and
	// exceeding the gRPC frame size limits.
	BatchMaxSize int

	// currentBatch is the in-memory buffer holding finished task results waiting
	// to be flushed. It is protected by the `mu` Mutex to prevent data races.
	currentBatch []*pb.TaskResult

	// resultCh is a funnel channel. Independent execution goroutines drop their
	// finished results into this channel, allowing the background batchProcessor
	// to safely aggregate them without blocking the worker's CPU threads.
	resultCh chan *pb.TaskResult

	// ActiveWorkerHeartBeatTimeout dictates how often the worker sends an array of
	// currently executing Task IDs to the scheduler. This tells the database to
	// extend the "visibility lease" on those tasks so they aren't marked as dead
	// and retried by another worker.
	ActiveWorkerHeartBeatTimeout time.Duration

	// Processor is the interface provided by the user. It contains the actual opaque,
	// business-logic execution code (Process(ctx, task)) that runs when a task arrives.
	Processor Processor

	// active_tasks is an in-memory set tracking the IDs of all tasks currently in-flight.
	// It is used to generate the active heartbeat payload and is fiercely protected
	// by the `mu` Mutex to prevent panics during concurrent reads/writes.
	active_tasks map[string]struct{}

	mu sync.RWMutex

	// client is the underlying gRPC stub used to establish the initial connection
	// to the scheduler cluster.
	client pb.SchedulerServiceClient

	// conn is the raw TCP connection to the gRPC server. It is stored on the struct
	// so it can be cleanly terminated during the worker's graceful shutdown phase.
	conn *grpc.ClientConn

	// stream is the active, long-lived bidirectional gRPC socket. It is heavily
	// multiplexed: the msgListener loop blocks on stream.Recv(), while the heartbeat
	// and result routines safely call stream.Send() concurrently.
	stream pb.SchedulerService_ConnectSessionClient

	// Logger is a structured logger pre-populated with the Worker's ID for highly
	// traceable distributed debugging.
	Logger *logrus.Entry

	// wg tracks all background goroutines (listeners, flushers, heartbeats). During
	// a shutdown, Close() waits for this counter to hit zero, guaranteeing no memory
	// leaks or orphaned processes are left behind.
	wg sync.WaitGroup

	// quit is a broadcast channel used for graceful shutdown. When w.Close() closes
	// this channel, every infinite select loop inside the worker instantly catches
	// the signal and cleanly terminates.
	quit chan struct{}

	// done is closed, exactly once through doneOnce, when the worker stops
	// working: its stream to the scheduler ended or Close was called. See Done.
	done     chan struct{}
	doneOnce sync.Once

	tracer trace.Tracer
}

type WorkerOpts struct {
	ID                           string
	WorkerHeartbeatInterval      time.Duration
	Tags                         []string
	SchedulerAddr                string
	BatchTask                    bool
	BatchTaskTimeout             time.Duration
	BatchMaxSize                 int
	ActiveWorkerHeartBeatTimeout time.Duration
	Processor                    Processor
	Logger                       logOtel.LoggerProvider
	TracerProvider               trace.TracerProvider
	Certs                        *tls.Config // enables mTLS to the scheduler when non-nil
}

func NewWorker(opts WorkerOpts) (*Worker, error) {

	// logger := logrus.New()
	// logger.SetFormatter(logrus.StandardLogger().Formatter)

	var grpcOpts []grpc.DialOption
	if opts.Certs != nil {
		creds := credentials.NewTLS(opts.Certs)
		grpcOpts = []grpc.DialOption{
			grpc.WithTransportCredentials(creds),
		}
	} else {
		grpcOpts = []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		}
	}

	logger := logrus.New()
	if opts.Logger == nil {
		hook := otellogrus.NewHook(
			"github.com/knightfall22/augusta/worker",
		)
		logger.AddHook(hook)
	} else {
		hook := otellogrus.NewHook(
			"github.com/knightfall22/augusta/worker",
			otellogrus.WithLoggerProvider(opts.Logger),
		)
		logger.AddHook(hook)
	}
	logger.SetFormatter(logrus.StandardLogger().Formatter)

	conn, err := grpc.NewClient(opts.SchedulerAddr, grpcOpts...)
	if err != nil {
		logger.Errorf("Cannot connect to scheduler: %v", err)
		return nil, err
	}

	client := pb.NewSchedulerServiceClient(conn)

	if opts.ID == "" {
		opts.ID = uuid.New().String()
	}

	if opts.WorkerHeartbeatInterval == 0 {
		opts.WorkerHeartbeatInterval = 15 * time.Second
	}

	if opts.BatchTaskTimeout == 0 {
		opts.BatchTaskTimeout = 5 * time.Second
	}

	if opts.BatchMaxSize == 0 {
		opts.BatchMaxSize = 50
	}

	if opts.ActiveWorkerHeartBeatTimeout == 0 {
		opts.ActiveWorkerHeartBeatTimeout = 2 * time.Second
	}

	var t trace.Tracer
	if opts.TracerProvider != nil {
		t = opts.TracerProvider.Tracer("github.com/knightfall22/augusta/worker")
	} else {
		t = otel.Tracer("github.com/knightfall22/augusta/worker")
	}

	return &Worker{
		ID:                           opts.ID,
		Tags:                         opts.Tags,
		WorkerHeartbeatInterval:      opts.WorkerHeartbeatInterval,
		SchedulerAddr:                opts.SchedulerAddr,
		BatchTask:                    opts.BatchTask,
		BatchTaskTimeout:             opts.BatchTaskTimeout,
		BatchMaxSize:                 opts.BatchMaxSize,
		Processor:                    opts.Processor,
		currentBatch:                 make([]*pb.TaskResult, 0, opts.BatchMaxSize),
		resultCh:                     make(chan *pb.TaskResult),
		ActiveWorkerHeartBeatTimeout: opts.ActiveWorkerHeartBeatTimeout,
		Logger:                       logger.WithField("worker", opts.ID),
		conn:                         conn,
		client:                       client,
		quit:                         make(chan struct{}),
		done:                         make(chan struct{}),
		active_tasks:                 make(map[string]struct{}),
		tracer:                       t,
	}, nil
}

func (w *Worker) Start(ctx context.Context) error {
	useLogger := w.Logger.WithField("method", "Start")

	stream, err := w.client.ConnectSession(ctx)
	if err != nil {
		useLogger.Errorf("Cannot start connect session: %v", err)
		return err
	}

	w.stream = stream

	//TODO: look into adding context to these functions or wrap ctx with stream context
	if err := w.workerHeartbeat(); err != nil {
		useLogger.Errorf("Cannot register with scheduler: %v", err)
		return err
	}
	w.msgListener()
	w.activeTaskHeartbeat()

	if w.BatchTask {
		w.batchProcessor()
	}

	useLogger.Info("Starting worker")
	return nil
}

// workerHeartbeat serves two critical purposes in the distributed lifecycle:
//  1. Handshake: It sends the initial Registration payload so the Control Plane
//     can create a WorkerSession in its Connection Registry.
//  2. Keep-Alive: It spins up a background goroutine to periodically ping the
//     Control Plane. This prevents the L4 Load Balancer from dropping an idle TCP
//     socket and prevents the Scheduler's Sweeper from prematurely evicting the session.
//
// It returns an error if the registration can't be sent; the caller owns the
// worker and decides whether to Close it.
func (w *Worker) workerHeartbeat() error {
	useLogger := w.Logger.WithField("method", "workerHeartbeat")

	if err := w.stream.Send(&pb.ClientMessage{
		Payload: &pb.ClientMessage_Register{
			Register: &pb.RegisterWorker{
				WorkerId:      w.ID,
				SupportedTags: w.Tags,
			},
		},
	}); err != nil {
		return err
	}

	w.wg.Go(func() {
		for {
			select {
			case <-w.quit:
				useLogger.Info("worker heartbeat stopped")
				return
			case <-w.stream.Context().Done():
				useLogger.Info("stream closed")
				w.markDone(w.stream.Context().Err())
				return
			case <-time.After(w.WorkerHeartbeatInterval):
				if err := w.stream.Send(&pb.ClientMessage{
					Payload: &pb.ClientMessage_Register{
						Register: &pb.RegisterWorker{
							WorkerId:      w.ID,
							SupportedTags: w.Tags,
						},
					},
				}); err != nil {
					useLogger.Errorf("failed to heartbeat message: %v", err)
					// Without heartbeats the scheduler evicts this worker, so
					// the session is over even if the stream isn't closed yet.
					w.markDone(err)
					return
				}
				useLogger.Infof("Sent heartbeat to scheduler")
			}
		}
	})

	return nil
}

// msgListener is the primary network ingress engine for the worker.
// It runs as a dedicated, infinite background goroutine that constantly listens
// to the gRPC bidirectional stream for incoming commands from the Control Plane.
//
// Crucially, this function acts ONLY as a router. It never executes the tasks
// itself.
func (w *Worker) msgListener() {
	w.wg.Go(func() {
		useLogger := w.Logger.WithField("method", "msgListener")

		for {
			select {
			case <-w.quit:
				useLogger.Info("msg listener stopped")
				return
			case <-w.stream.Context().Done():
				useLogger.Info("stream closed")
				w.markDone(w.stream.Context().Err())
				return
			default:
			}
			// Every end of the stream surfaces here, since this loop is always
			// reading: the server returning (io.EOF), the connection dropping,
			// or a gateway refusing the stream.
			msg, err := w.stream.Recv()
			if err == io.EOF {
				useLogger.Errorf("server closed the stream: %v", err)
				w.markDone(err)
				return
			}
			if err != nil {
				useLogger.Errorf("failed to receive message: %v", err)
				w.markDone(err)
				return
			}

			switch msg.Payload.(type) {
			case *pb.ServerMessage_Tasks:
				useLogger.Infof("received %d tasks from scheduler", len(msg.GetTasks().GetTasks()))
				if w.BatchTask == true {
					w.performBatchWork(msg.GetTasks().GetTasks())
				} else {
					w.performWork(msg.GetTasks().GetTasks())
				}
			case *pb.ServerMessage_Ack:
				useLogger.Infof("Received ack from scheduler")
			}
		}
	})
}

// performWork is responsible for executing a batch of tasks immediately and
// reporting their results back to the Control Plane one by one.
//
// This function implements the "Fan-Out" concurrency pattern. It iterates over
// the incoming batch and spins up an isolated, independent goroutine for each
// task, returning almost instantly so the msgListener is never blocked.
func (w *Worker) performWork(tasks []*pb.Task) {
	for _, t := range tasks {
		w.mu.Lock()
		w.active_tasks[t.Id] = struct{}{}
		w.mu.Unlock()

		go func() {
			task := domain.DeserializeFromProtobuf(t)
			dispatchTime := t.DispatchTime
			receviedLag := time.Since(time.UnixMilli(t.DispatchTime)).Seconds()

			parentCtx := task.ExtractParentTrace()

			//extract inception trace metadata(original trace from scheduler server POST /tasks)
			carrier := propagation.MapCarrier(t.TraceMetadata)
			inceptionCtx := otel.GetTextMapPropagator().Extract(context.Background(), carrier)

			ctx, span := w.tracer.Start(parentCtx, "perform_work", trace.WithLinks(
				trace.Link{
					SpanContext: trace.SpanContextFromContext(inceptionCtx),
				},
			))

			logger := w.Logger.WithContext(ctx).WithField("method", "performWork")

			span.SetAttributes(
				attribute.String("task.id", t.Id),
				attribute.String("task.name", t.Name),
				attribute.String("task.type", t.TaskType),
			)
			defer span.End()

			ctx, cancel := context.WithCancel(ctx)
			defer cancel()

			defer func() {
				if r := recover(); r != nil {
					logger.Errorf("CRITICAL: Processor panicked on task %s: %v", t.Id, r)

					w.sendTaskResult(&sendTaskResult{
						ctx:           ctx,
						id:            task.ID,
						status:        pb.Status_ERROR,
						errMsg:        "worker panicked",
						dispatch_time: dispatchTime,
						received_lag:  receviedLag,
					})
				}

				w.mu.Lock()
				delete(w.active_tasks, t.Id)
				w.mu.Unlock()

			}()

			executionTime := time.Now()
			if err := w.Processor.Process(ctx, task); err != nil {
				logger.Errorf("failed to process task %s: %v", task.ID, err)
				w.sendTaskResult(&sendTaskResult{
					ctx:           ctx,
					id:            task.ID,
					status:        pb.Status_ERROR,
					errMsg:        err.Error(),
					dispatch_time: dispatchTime,
					received_lag:  receviedLag,
					executionLag:  time.Since(executionTime).Seconds(),
				})
				return
			}

			if err := w.sendTaskResult(&sendTaskResult{
				ctx:           ctx,
				id:            task.ID,
				status:        pb.Status_OK,
				errMsg:        "",
				dispatch_time: dispatchTime,
				received_lag:  receviedLag,
				executionLag:  time.Since(executionTime).Seconds(),
			}); err != nil {
				logger.Errorf("failed to send task result for task %s: %v", task.ID, err)
				return
			}
		}()
	}

}

type sendTaskResult struct {
	ctx           context.Context
	id            string
	status        pb.Status
	errMsg        string
	received_lag  float64
	dispatch_time int64
	executionLag  float64
}

func (w *Worker) sendTaskResult(taskResult *sendTaskResult) error {
	useLogger := w.Logger.WithContext(taskResult.ctx).WithField("method", "sendTaskResult")

	outCarrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(taskResult.ctx, outCarrier)

	_, span := w.tracer.Start(taskResult.ctx, "send_task_result")
	defer span.End()

	err := w.stream.Send(&pb.ClientMessage{
		Payload: &pb.ClientMessage_TaskResult{
			TaskResult: &pb.TaskResult{
				TaskId:        taskResult.id,
				Status:        taskResult.status,
				ErrorMessage:  taskResult.errMsg,
				WorkerId:      w.ID,
				TraceMetadata: outCarrier,
				DispatchTime:  taskResult.dispatch_time,
				ReceivedLag:   taskResult.received_lag,
				ExecutionLag:  taskResult.executionLag,
			},
		},
	})

	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		useLogger.Errorf("failed to send task result: %v", err)
		return err
	}

	return nil
}

// performBatchWork implements a high-throughput, fan-out execution model.
// Unlike performWork (which writes results directly to the network), this function
// funnels all finished results into an internal Go channel (w.resultCh).
// This allows the background 'batchProcessor' loop to aggregate them and send them
// to the Control Plane in large, network-efficient chunks.
func (w *Worker) performBatchWork(tasks []*pb.Task) {
	for _, t := range tasks {
		w.mu.Lock()
		w.active_tasks[t.Id] = struct{}{}
		w.mu.Unlock()

		go func() {
			task := domain.DeserializeFromProtobuf(t)
			receviedLag := time.Since(time.UnixMilli(t.DispatchTime)).Seconds()

			parentCtx := task.ExtractParentTrace()

			//extract inception trace metadata(original trace from scheduler server POST /tasks)
			carrier := propagation.MapCarrier(t.TraceMetadata)
			inceptionCtx := otel.GetTextMapPropagator().Extract(context.Background(), carrier)

			ctx, span := w.tracer.Start(parentCtx, "perform_batch_work", trace.WithLinks(
				trace.Link{
					SpanContext: trace.SpanContextFromContext(inceptionCtx),
				},
			))

			logger := w.Logger.WithContext(ctx).WithField("method", "performBatchWork")

			span.SetAttributes(
				attribute.String("task.id", t.Id),
				attribute.String("task.name", t.Name),
				attribute.String("task.type", t.TaskType),
			)
			defer span.End()

			ctx, cancel := context.WithCancel(ctx)
			defer cancel()

			defer func() {
				if r := recover(); r != nil {
					logger.Errorf("CRITICAL: Processor panicked on task %s: %v", t.Id, r)

					outCarrier := propagation.MapCarrier{}
					otel.GetTextMapPropagator().Inject(ctx, outCarrier)

					result := &pb.TaskResult{
						TaskId:        t.Id,
						Status:        pb.Status_ERROR,
						ErrorMessage:  "worker panic",
						TraceMetadata: outCarrier,
						ReceivedLag:   receviedLag,
						DispatchTime:  t.DispatchTime,
					}

					select {
					case w.resultCh <- result:
					case <-w.stream.Context().Done():
						logger.Error("stream context cancelled, closing batch woker")
					case <-w.quit:
						logger.Error("closing batch woker")
					}

				}

				w.mu.Lock()
				delete(w.active_tasks, t.Id)
				w.mu.Unlock()

			}()

			executionTime := time.Now()
			if err := w.Processor.Process(ctx, task); err != nil {
				logger.Errorf("failed to process task %s: %v", task.ID, err)

				outCarrier := propagation.MapCarrier{}
				otel.GetTextMapPropagator().Inject(ctx, outCarrier)

				result := &pb.TaskResult{
					TaskId:        t.Id,
					Status:        pb.Status_ERROR,
					ErrorMessage:  err.Error(),
					TraceMetadata: outCarrier,
					DispatchTime:  t.DispatchTime,
					ReceivedLag:   receviedLag,
					ExecutionLag:  time.Since(executionTime).Seconds(),
				}

				select {
				case w.resultCh <- result:
				case <-w.stream.Context().Done():
					logger.Error("stream context cancelled, closing batch woker")
					return
				case <-w.quit:
					logger.Error("closing batch woker")
					return
				}
			}

			outCarrier := propagation.MapCarrier{}
			otel.GetTextMapPropagator().Inject(ctx, outCarrier)

			result := &pb.TaskResult{
				TaskId:        t.Id,
				Status:        pb.Status_OK,
				ErrorMessage:  "",
				TraceMetadata: outCarrier,
				DispatchTime:  t.DispatchTime,
				ReceivedLag:   receviedLag,
				ExecutionLag:  time.Since(executionTime).Seconds(),
			}

			select {
			case w.resultCh <- result:
			case <-w.stream.Context().Done():
				logger.Error("stream context cancelled, closing batch woker")
				return
			case <-w.quit:
				logger.Error("closing batch woker")
				return
			}
		}()
	}

}

func (w *Worker) batchProcessor() {
	ticker := time.NewTicker(w.BatchTaskTimeout)

	w.wg.Go(func() {
		for {
			select {
			case <-w.quit:
				return
			case <-w.stream.Context().Done():
				w.markDone(w.stream.Context().Err())
				return
			case <-ticker.C:
				w.mu.RLock()
				batchLength := len(w.currentBatch)
				w.mu.RUnlock()
				if batchLength > 0 {
					w.flushBatchTask()
				}
			case result := <-w.resultCh:
				w.mu.Lock()
				w.currentBatch = append(w.currentBatch, result)
				batchLength := len(w.currentBatch)
				w.mu.Unlock()

				if batchLength >= w.BatchMaxSize {
					w.flushBatchTask()
				}
			}
		}
	})
}

func (w *Worker) flushBatchTask() {
	w.mu.Lock()
	batch := w.currentBatch
	w.currentBatch = make([]*pb.TaskResult, 0)
	w.mu.Unlock()

	ctx, span := w.tracer.Start(context.Background(), "flush_batch_task")
	span.SetAttributes(
		attribute.Int("batch.size", len(batch)),
		attribute.String("worker.id", w.ID),
	)
	defer span.End()

	useLogger := w.Logger.WithContext(ctx).WithField("method", "flushBatchTask")

	outCarrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, outCarrier)

	if err := w.stream.Send(&pb.ClientMessage{
		Payload: &pb.ClientMessage_TaskResultBatch{
			TaskResultBatch: &pb.TaskResultBatch{
				WorkerId:      w.ID,
				Results:       batch,
				TraceMetadata: outCarrier,
			},
		},
	}); err != nil {
		useLogger.Errorf("error flushing task batch: %v", err)
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		return
	}

	useLogger.Info("flushed task batch")
}

// activeTaskHeartbeat runs as a continuous background goroutine. Its sole purpose
// is to aggregate the IDs of all tasks currently executing on this worker and
// send them to the Control Plane at a regular interval (ActiveWorkerHeartBeatTimeout).
//
// The Control Plane uses this payload to execute an update of the tasks in the storage engine, pushing the
// `visibility_timeout` of these specific tasks further into the future.
// If this loop stops, the Scheduler's Reaper will assume the worker died,
// mark the tasks as abandoned, and re-queue them for other workers to pick up.
func (w *Worker) activeTaskHeartbeat() {
	ticker := time.NewTicker(w.ActiveWorkerHeartBeatTimeout)
	w.wg.Go(func() {
		useLogger := w.Logger.WithField("method", "activeTaskHeartbeat")

		for {
			select {
			case <-w.quit:
				useLogger.Info("stopping activeTaskHeartbeat")
				return
			case <-w.stream.Context().Done():
				useLogger.Info("stream closed")
				w.markDone(w.stream.Context().Err())
				return
			case <-ticker.C:
				activeTasks := w.activeTasksSlice()

				if len(activeTasks) == 0 {
					continue
				}

				if err := w.stream.Send(&pb.ClientMessage{
					Payload: &pb.ClientMessage_TaskHeartbeat{
						TaskHeartbeat: &pb.TaskHeartbeat{
							WorkerId:      w.ID,
							ActiveTaskIds: activeTasks,
						},
					},
				}); err != nil {
					useLogger.Errorf("failed to task heartbeat: %v", err)
					// Without these the scheduler's reaper re-queues the running
					// tasks, so the session is over.
					w.markDone(err)
					return
				}
				useLogger.Infof("Sent task heartbeat to scheduler for %d tasks", len(activeTasks))
			}
		}
	})
}

func (w *Worker) activeTasksSlice() []string {
	w.mu.RLock()
	result := make([]string, len(w.active_tasks))

	i := 0
	for k := range w.active_tasks {
		result[i] = k
		i++
	}
	w.mu.RUnlock()
	return result
}

// Done returns a channel that is closed when the worker stops working: its
// stream to the scheduler ended (the scheduler went away, the connection
// dropped, a gateway refused the stream), a heartbeat could not be sent, or
// Close was called. Like ctx.Done(), any number of goroutines can wait on it.
//
// The worker does not reconnect. A program that should keep working can treat
// Done as fatal and exit, so its supervisor (e.g. Kubernetes) restarts it and
// it dials the scheduler again:
//
//	select {
//	case <-quit:
//		worker.Close()
//	case <-worker.Done():
//		worker.Close()
//		os.Exit(1)
//	}
func (w *Worker) Done() <-chan struct{} {
	return w.done
}

// markDone closes done the first time it is called; later calls do nothing.
// Several goroutines notice a dead stream at about the same time, and closing
// a channel twice panics. cause is logged; nil means a deliberate Close.
func (w *Worker) markDone(cause error) {
	w.doneOnce.Do(func() {
		if cause != nil {
			w.Logger.WithField("method", "markDone").Errorf("Lost session with scheduler: %v", cause)
		}
		close(w.done)
	})
}

func (w *Worker) Close() {
	w.markDone(nil)
	close(w.quit)
	w.conn.Close()
	w.wg.Wait()
	close(w.resultCh)
	w.Logger.Info("worker closed")
}
