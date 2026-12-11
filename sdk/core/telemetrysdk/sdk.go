package telemetrysdk

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	endpointEnv = "OTEL_EXPORTER_OTLP_ENDPOINT"
	timeoutEnv  = "OTEL_EXPORTER_OTLP_TIMEOUT" // milliseconds, the standard variable; also bounds the shutdown flush
)

// Run is what a service main calls: Start that can neither fail nor block the startup (a failure is logged and the
// service runs without telemetry) and a stop to defer, whose flush of the queued records is bounded by
// OTEL_EXPORTER_OTLP_TIMEOUT (10 s without it).
func Run(ctx context.Context, serviceName string) (stop func()) {
	shutdown, err := Start(ctx, serviceName)
	if err != nil {
		slog.Warn("telemetry export disabled: the SDK did not start", "error", err)
		return func() {}
	}
	timeout := 10 * time.Second
	if ms, err := strconv.Atoi(os.Getenv(timeoutEnv)); err == nil && ms > 0 {
		timeout = time.Duration(ms) * time.Millisecond
	}
	return func() {
		flush, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := shutdown(flush); err != nil {
			slog.Warn("telemetry flush at shutdown did not complete", "error", err)
		}
	}
}

// Start installs the global tracer and logger providers and returns the shutdown that flushes them. Without
// OTEL_EXPORTER_OTLP_ENDPOINT the process stays on the OpenTelemetry no-op providers (a warning is logged), so a
// local run needs no Collector; every deployed Egregon service sets it.
//
// Properties that are contracts of the telemetry pipeline:
//   - the Resource is the service identity only (service.name, service.instance.id from the Pod name, plus standard
//     OTEL_SERVICE_NAME / OTEL_RESOURCE_ATTRIBUTES); tenant context is record-level, never Resource;
//   - sampling is always_on: a record is never dropped because a caller's trace was unsampled;
//   - spans and LogRecords go through batch processors with bounded queues (OTEL_BSP_* / OTEL_BLRP_* env, default
//     2048 records); a full queue drops the new record and never blocks the caller. Drops and export errors are
//     logged by the SDK through slog (counts and error text only, never record content);
//   - only the W3C trace context is propagated; baggage is not, so no client-supplied value becomes an authority.
func Start(ctx context.Context, serviceName string) (func(context.Context) error, error) {
	if os.Getenv(endpointEnv) == "" {
		slog.Warn("telemetry export disabled: " + endpointEnv + " is not set")
		return func(context.Context) error { return nil }, nil
	}
	otel.SetLogger(logr.FromSlogHandler(slog.Default().Handler()))
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { slog.Warn("telemetry export error", "error", err) }))

	res, err := resource.New(ctx,
		resource.WithAttributes(attribute.String("service.name", serviceName), attribute.String("service.instance.id", os.Getenv("HOSTNAME"))),
		resource.WithFromEnv(),
	)
	if err != nil {
		return nil, err
	}
	traceExporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, err
	}
	logExporter, err := otlploggrpc.New(ctx)
	if err != nil {
		return nil, errors.Join(err, traceExporter.Shutdown(ctx))
	}
	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithBatcher(traceExporter),
	)
	loggerProvider := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExporter)),
	)
	otel.SetTracerProvider(tracerProvider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	global.SetLoggerProvider(loggerProvider)
	return func(ctx context.Context) error {
		return errors.Join(tracerProvider.Shutdown(ctx), loggerProvider.Shutdown(ctx))
	}, nil
}
