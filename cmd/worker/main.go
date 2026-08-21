package main

import (
	"context"
	"errors"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/knightfall22/augusta"
	"github.com/knightfall22/augusta/internal/domain"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkresource "go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
	"go.opentelemetry.io/otel/trace"
)

type Processor struct {
}

func (p Processor) Process(ctx context.Context, task *domain.Task) error {
	//randomly throw an error
	if rand.Intn(10) == 0 {
		return errors.New("failed to process task")
	}

	log.Printf("Processing Task: %s", task.ID)
	return nil
}

var (
	// logger            *slog.Logger
	tracer            trace.Tracer
	resource          *sdkresource.Resource
	initResourcesOnce sync.Once
)

func initResource(ctx context.Context) *sdkresource.Resource {
	initResourcesOnce.Do(func() {
		extraResources, _ := sdkresource.New(
			ctx,
			sdkresource.WithAttributes(
				semconv.ServiceName("augusta-worker"),
			),
			sdkresource.WithOS(),
			sdkresource.WithProcess(),
			sdkresource.WithContainer(),
			sdkresource.WithHost(),
		)
		resource, _ = sdkresource.Merge(
			sdkresource.Default(),
			extraResources,
		)
	})
	return resource
}

func initLoggerProvider() *sdklog.LoggerProvider {
	ctx := context.Background()

	logExporter, err := otlploghttp.New(ctx, otlploghttp.WithInsecure())
	if err != nil {
		return nil
	}

	loggerProvider := sdklog.NewLoggerProvider(
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExporter)),
		sdklog.WithResource(initResource(ctx)),
	)
	global.SetLoggerProvider(loggerProvider)

	return loggerProvider
}

func initTracerProvider(ctx context.Context) *sdktrace.TracerProvider {
	exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithInsecure())
	if err != nil {
		// logger.Error(fmt.Sprintf("new otlp trace http exporter failed: %v", err))
		log.Panicf("new otlp trace http exporter failed: %v", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(initResource(ctx)),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	return tp
}

func main() {
	ctx := context.Background()

	tp := initTracerProvider(ctx)
	defer tp.Shutdown(ctx)

	loggerProvider := initLoggerProvider()
	defer loggerProvider.Shutdown(ctx)

	worker, err := augusta.NewWorker(augusta.WorkerOpts{
		// ID:             "b554327d-eee0-46b7-b432-d9898cb84c96",
		SchedulerAddr:  "127.0.0.1:50051",
		Processor:      Processor{},
		TracerProvider: tp,
		Logger:         loggerProvider,
		// BatchTask:      true,
		Tags: []string{"local", "docker"},
	})

	if err != nil {
		log.Fatal(err)
	}

	if err := worker.Start(ctx); err != nil {
		log.Fatal(err)
	}

	//Note: this is not a blocking call and will return immediately
	//ensure you have a to prevent the program from exiting

	quit := make(chan os.Signal, 1)

	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	worker.Close()
}
