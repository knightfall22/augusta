package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/knightfall22/augusta"
	mongoStorage "github.com/knightfall22/augusta/internal/storage/mongodb"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdkresource "go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
)

var (
	resource          *sdkresource.Resource
	initResourcesOnce sync.Once
)

func initResource(ctx context.Context) *sdkresource.Resource {
	initResourcesOnce.Do(func() {
		extraResources, _ := sdkresource.New(
			ctx,
			sdkresource.WithAttributes(
				semconv.ServiceName("augusta-scheduler"),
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

func initMeterProvider() *sdkmetric.MeterProvider {
	ctx := context.Background()

	exporter, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithInsecure())
	if err != nil {
		log.Panicf("new otlp metric http exporter failed: %v", err)
	}

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exporter)),
		sdkmetric.WithResource(initResource(ctx)),
	)
	otel.SetMeterProvider(mp)
	return mp
}

// Todo: Change to use .env file
func main() {
	ctx := context.Background()

	tp := initTracerProvider(ctx)
	defer tp.Shutdown(ctx)

	loggerProvider := initLoggerProvider()
	defer loggerProvider.Shutdown(ctx)

	mp := initMeterProvider()
	defer mp.Shutdown(ctx)

	dbName := "augusta"
	uri := "mongodb+srv://viktorhadrian066_db_user:348HStKudVJbgJC@augusta.n3qffzj.mongodb.net/?appName=Augusta"
	store, err := mongoStorage.NewMongoStore(dbName, uri, tp, loggerProvider)
	if err != nil {
		panic(err)
	}

	scheduler, err := augusta.NewScheduler(augusta.SchedulerOptions{
		GRPCPort:          50051,
		StorageEngine:     store,
		LeaseStorage:      store,
		LeaseDuration:     5,
		DispatcherTimeout: 5,
		Logger:            loggerProvider,
		TracerProvider:    tp,
		MeterProvider:     mp,
	})

	if err != nil {
		panic(err)
	}

	schedulerServer := augusta.NewSchedulerServer(
		"127.0.0.1:8080",
		scheduler,
		loggerProvider,
		tp,
		mp,
	)

	if err := schedulerServer.Start(); err != nil {
		panic(err)
	}

	//Note: this is not a blocking call and will return immediately
	//ensure you have a to prevent the program from exiting

	quit := make(chan os.Signal, 1)

	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	schedulerServer.Stop()

	time.Sleep(5 * time.Second)
}
