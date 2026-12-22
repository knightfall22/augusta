package augusta

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"

	"go.opentelemetry.io/contrib/bridges/otellogrus"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	logOtel "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/knightfall22/augusta/internal/domain"
	"github.com/knightfall22/augusta/kms"
	"github.com/knightfall22/augusta/kms/keygen"
	"github.com/knightfall22/augusta/utils"
	"github.com/sirupsen/logrus"
)

type KeyStore interface {
	GetKeyByHash(ctx context.Context, hash []byte) (*kms.Record, error)
}

type SchedulerServer struct {
	Router    *http.ServeMux
	Address   string
	Scheduler *Scheduler

	srv      *http.Server
	keyStore KeyStore
	secure   bool

	logger *logrus.Logger

	tracer trace.Tracer
}

func (s *SchedulerServer) initRouter() error {
	s.Router = http.NewServeMux()

	s.Router.HandleFunc("POST /tasks", s.AddTask)
	s.Router.HandleFunc("GET /tasks", s.GetTasks)
	s.Router.HandleFunc("GET /tasks/{id}", s.GetTask)
	s.Router.HandleFunc("GET /tasks/{id}/stats", s.GetTaskStats)
	s.Router.HandleFunc("DELETE /tasks/{id}", s.DeleteTask)
	s.Router.HandleFunc("DELETE /tasks/{id}/disable", s.DisableTask)
	s.Router.HandleFunc("PATCH /tasks/{id}/enable", s.EnableTask)
	return nil
}

func (s *SchedulerServer) Authentication(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		logger := s.logger.WithContext(r.Context()).WithField("middleware", "Authentication")
		if !s.secure {
			next.ServeHTTP(w, r)
			return
		}

		//extract bearer token
		token, err := extractBearerToken(r)
		if err != nil {
			s.renderJSONError(w, err.Error(), http.StatusUnauthorized)
			return
		}

		if !keygen.ValidFormat(token) {
			logger.Error("token invalid")
			s.renderJSONError(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		hash := keygen.HashKey(token)

		key, err := s.keyStore.GetKeyByHash(r.Context(), hash)
		if err != nil {
			logger.Error(err)
			s.renderJSONError(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		if key.Status != kms.Active {
			logger.Errorf("requested key is invalid %s", key.Status)
			s.renderJSONError(w, "key invalid", http.StatusUnauthorized)
			return
		}

		ctx := WithCaller(r.Context(), Caller{KeyID: key.Id, Name: key.Name, Hint: key.Hint})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func extractBearerToken(r *http.Request) (string, error) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", errors.New("unauthorized")
	}

	scheme, token, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", errors.New("unauthorized")
	}

	token = strings.TrimSpace(token)
	if token == "" {
		return "", errors.New("unauthorized")
	}

	return token, nil
}

func NewSchedulerServer(address string,
	scheduler *Scheduler,
	lp logOtel.LoggerProvider,
	tp trace.TracerProvider,
	mp metric.MeterProvider,
	secure bool,
	keyStore KeyStore,
) *SchedulerServer {
	var t trace.Tracer
	if tp != nil {
		t = tp.Tracer("github.com/knightfall22/augusta/server")
	} else {
		t = otel.Tracer("github.com/knightfall22/augusta/server")
	}

	logger := logrus.New()
	hook := otellogrus.NewHook(
		"github.com/knightfall22/augusta/server",
		otellogrus.WithLoggerProvider(lp),
	)
	logger.AddHook(hook)
	logger.SetFormatter(logrus.StandardLogger().Formatter)

	return &SchedulerServer{
		Address:   address,
		Scheduler: scheduler,
		logger:    logger,
		tracer:    t,
		secure:    secure,
		keyStore:  keyStore,
	}
}

func (s *SchedulerServer) Start() error {
	s.initRouter()
	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", s.HTTPHealthCheck)
	root.HandleFunc("GET /leader", s.HTTPLeaderProbe)
	root.Handle("/", s.Authentication(s.Router))

	s.srv = &http.Server{
		Addr: s.Address,
		Handler: otelhttp.NewHandler(root, "augusta-scheduler-server",
			otelhttp.WithFilter(func(r *http.Request) bool {
				return r.URL.Path != "/leader" && r.URL.Path != "/healthz"
			})),
	}

	//Todo: Instrument Scheduler
	if err := s.Scheduler.Start(); err != nil {
		return err
	}

	go func() {
		s.logger.Infof("[INFO] Starting scheduler server on %s", s.Address)
		if err := s.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Listen and serve error: %v\n", err)
		}
	}()

	return nil
}

func (s *SchedulerServer) GetTasks(w http.ResponseWriter, r *http.Request) {
	ctx, span := s.tracer.Start(r.Context(), "scheduler_server.get_tasks")
	defer span.End()

	logger := s.logger.WithContext(ctx).WithField("method", "GetTasks")

	w.Header().Set("Content-Type", "application/json")

	status := r.URL.Query().Get("status")
	limit, offset := utils.ParsePagination(r)

	tasks, err := s.Scheduler.GetAllTasks(ctx, status, limit, offset)
	if err != nil {
		span.SetStatus(otelcodes.Error, err.Error())
		span.SetAttributes(
			attribute.Int("status.code", http.StatusInternalServerError),
			attribute.String("error.message", err.Error()),
		)

		logger.Error(err)
		w.WriteHeader(http.StatusInternalServerError)
		response := domain.APIResponse{
			Status:  "error",
			Error:   true,
			Message: "error getting tasks",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	span.SetAttributes(
		attribute.Int64("tasks.count", tasks.TotalCount),
		attribute.Bool("tasks.has_next_page", tasks.HasNextPage),
	)

	w.WriteHeader(http.StatusOK)
	response := domain.APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Tasks fetched successfully",
		Data:    tasks,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *SchedulerServer) AddTask(w http.ResponseWriter, r *http.Request) {
	ctx, span := s.tracer.Start(r.Context(), "scheduler_server.add_task")
	defer span.End()

	logger := s.logger.WithContext(ctx).WithField("method", "AddTask")
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()

	w.Header().Set("Content-Type", "application/json")
	var task *domain.AddTask
	if err := d.Decode(&task); err != nil {
		logger.Error(err)

		span.SetStatus(otelcodes.Error, err.Error())
		span.SetAttributes(
			attribute.Int("status.code", http.StatusInternalServerError),
			attribute.String("error.message", err.Error()),
		)

		w.WriteHeader(http.StatusInternalServerError)
		response := domain.APIResponse{
			Status:  "error",
			Error:   true,
			Message: "error decoding request body",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	if err := task.Validate(); err != nil {
		logger.Error(err)

		span.SetStatus(otelcodes.Error, err.Error())
		span.SetAttributes(
			attribute.Int("status.code", http.StatusBadRequest),
			attribute.String("error.message", err.Error()),
		)

		w.WriteHeader(http.StatusBadRequest)
		response := domain.APIResponse{
			Status:  "error",
			Error:   true,
			Message: err.Error(),
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	if err := s.Scheduler.AddTask(ctx, task); err != nil {
		logger.Error(err)

		span.SetStatus(otelcodes.Error, err.Error())
		span.SetAttributes(
			attribute.Int("status.code", http.StatusBadRequest),
			attribute.String("error.message", err.Error()),
		)

		w.WriteHeader(http.StatusInternalServerError)
		response := domain.APIResponse{
			Status:  "error",
			Error:   true,
			Message: "error adding task",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	w.WriteHeader(http.StatusCreated)
	response := domain.APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Task added successfully",
		Data:    nil,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *SchedulerServer) GetTask(w http.ResponseWriter, r *http.Request) {
	ctx, span := s.tracer.Start(r.Context(), "scheduler_server.get_task")
	defer span.End()

	logger := s.logger.WithContext(ctx).WithField("method", "GetTask")
	taskID := r.PathValue("id")

	w.Header().Set("Content-Type", "application/json")
	task, err := s.Scheduler.GetTask(ctx, taskID)
	if err != nil {
		logger.Error(err)
		var response domain.APIResponse
		if err == utils.ErrNoTaskFound {
			span.SetStatus(otelcodes.Error, err.Error())
			span.SetAttributes(
				attribute.Int("status.code", http.StatusNotFound),
				attribute.String("error.message", err.Error()),
			)

			w.WriteHeader(http.StatusNotFound)
			response = domain.APIResponse{
				Status:  "error",
				Error:   true,
				Message: "task not found",
				Data:    nil,
			}
			json.NewEncoder(w).Encode(response)
			return
		} else {
			span.SetStatus(otelcodes.Error, err.Error())
			span.SetAttributes(
				attribute.Int("status.code", http.StatusInternalServerError),
				attribute.String("error.message", err.Error()),
			)

			w.WriteHeader(http.StatusInternalServerError)
			response := domain.APIResponse{
				Status:  "error",
				Error:   true,
				Message: "error getting task",
				Data:    nil,
			}
			json.NewEncoder(w).Encode(response)

			return
		}
	}

	w.WriteHeader(http.StatusOK)
	response := domain.APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Task fetched successfully",
		Data:    task,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *SchedulerServer) GetTaskStats(w http.ResponseWriter, r *http.Request) {
	logger := s.logger.WithContext(r.Context()).WithField("method", "GetTaskStats")
	taskID := r.PathValue("id")

	w.Header().Set("Content-Type", "application/json")

	status := r.URL.Query().Get("status")
	limit, offset := utils.ParsePagination(r)

	stats, err := s.Scheduler.GetTaskStatsList(r.Context(), taskID, status, limit, offset)
	if err != nil {
		logger.Error(err)
		w.WriteHeader(http.StatusInternalServerError)
		response := domain.APIResponse{
			Status:  "error",
			Error:   true,
			Message: "error getting task stats",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	w.WriteHeader(http.StatusOK)
	response := domain.APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Task stats fetched successfully",
		Data:    stats,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *SchedulerServer) DisableTask(w http.ResponseWriter, r *http.Request) {
	ctx, span := s.tracer.Start(r.Context(), "scheduler_server.disable_task")
	defer span.End()

	logger := s.logger.WithContext(ctx).WithField("method", "DeleteTask")
	taskID := r.PathValue("id")

	w.Header().Set("Content-Type", "application/json")
	if err := s.Scheduler.DisableTask(ctx, taskID); err != nil {
		span.SetStatus(otelcodes.Error, err.Error())
		span.SetAttributes(
			attribute.Int("status.code", http.StatusInternalServerError),
			attribute.String("error.message", err.Error()),
		)

		logger.Error(err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	response := domain.APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Task disables successfully",
		Data:    nil,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *SchedulerServer) DeleteTask(w http.ResponseWriter, r *http.Request) {
	ctx, span := s.tracer.Start(r.Context(), "scheduler_server.delete_task")
	defer span.End()

	logger := s.logger.WithContext(ctx).WithField("method", "DeleteTask")
	taskID := r.PathValue("id")

	w.Header().Set("Content-Type", "application/json")
	if err := s.Scheduler.DeleteTask(ctx, taskID); err != nil {
		span.SetStatus(otelcodes.Error, err.Error())
		span.SetAttributes(
			attribute.Int("status.code", http.StatusInternalServerError),
			attribute.String("error.message", err.Error()),
		)

		logger.Error(err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	response := domain.APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Task deleted successfully",
		Data:    nil,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *SchedulerServer) EnableTask(w http.ResponseWriter, r *http.Request) {
	ctx, span := s.tracer.Start(r.Context(), "scheduler_server.enable_task")
	defer span.End()

	logger := s.logger.WithContext(ctx).WithField("method", "EnableTask")
	taskID := r.PathValue("id")

	w.Header().Set("Content-Type", "application/json")
	if err := s.Scheduler.EnableTask(ctx, taskID); err != nil {
		span.SetStatus(otelcodes.Error, err.Error())
		span.SetAttributes(
			attribute.Int("status.code", http.StatusInternalServerError),
			attribute.String("error.message", err.Error()),
		)

		logger.Error(err)
		s.renderJSONError(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	response := domain.APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Task enabled successfully",
		Data:    nil,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *SchedulerServer) HTTPHealthCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	ctx, span := s.tracer.Start(r.Context(), "scheduler_server.http_health_check")
	defer span.End()

	logger := s.logger.WithContext(ctx).WithField("method", "HTTPHealthCheck")

	if err := s.Scheduler.ctx.Err(); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		response := domain.APIResponse{
			Status:  "down",
			Error:   true,
			Message: s.Scheduler.ctx.Err().Error(),
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)

		logger.Errorf("health check failed %v", err)
		return
	} else if err := s.Scheduler.StorageEngine.CheckConnection(r.Context()); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		response := domain.APIResponse{
			Status:  "down",
			Error:   true,
			Message: err.Error(),
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)

		logger.Errorf("health check failed %v", err)
		return
	}

	w.WriteHeader(http.StatusOK)
	response := domain.APIResponse{
		Status:  "up",
		Error:   false,
		Message: "OK",
		Data:    nil,
	}
	json.NewEncoder(w).Encode(response)
}

// The Leader Probe (For the gRPC Worker Target Group)
// The Load Balancer uses this to route long-lived worker streams.
// It returns 200 OK ONLY if this node holds the database lease.
func (s *SchedulerServer) HTTPLeaderProbe(w http.ResponseWriter, r *http.Request) {

	ctx, span := s.tracer.Start(r.Context(), "scheduler_server.http_leader_probe")
	defer span.End()

	logger := s.logger.WithContext(ctx).WithField("method", "HTTPLeaderProbe")

	w.Header().Set("Content-Type", "application/json")

	state := s.Scheduler.GetState()
	if state == Leader {
		logger.Infof("scheduler[%s] is the leader", s.Scheduler.ID)
		w.WriteHeader(http.StatusOK)
		response := domain.APIResponse{
			Status:  "ok",
			Error:   false,
			Message: "OK",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	logger.Infof("scheduler[%s] is not the leader", s.Scheduler.ID)
	w.WriteHeader(http.StatusServiceUnavailable)
	response := domain.APIResponse{
		Status:  "error",
		Error:   true,
		Message: "Not the leader",
		Data:    nil,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *SchedulerServer) Stop() error {
	ctx, span := s.tracer.Start(context.Background(), "scheduler_server.stop")
	defer span.End()

	useLogger := s.logger.WithContext(ctx)

	if err := s.srv.Shutdown(ctx); err != nil {
		useLogger.Errorf("error closing server on %s", s.Address)
		return err
	}

	if err := s.Scheduler.Stop(); err != nil {
		useLogger.Errorf("error stopping scheduler[%s]", s.Scheduler.ID)
		return err
	}

	useLogger.Infof("Stopped scheduler server on %s", s.Address)
	return nil
}

func (s *SchedulerServer) renderJSONError(w http.ResponseWriter, message string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(domain.APIResponse{
		Status:  "error",
		Error:   true,
		Message: message,
		Data:    nil,
	})
}
