// Package tracing joins the steps of one job into one OpenTelemetry trace.
//
// The steps run in different processes and may be hours apart, so the trace
// context is stored with the job instead of travelling in memory or in Kafka.
package tracing

import (
	"context"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const key = "traceparent"

var w3c = propagation.TraceContext{}

// Setup sends traces to OTEL_EXPORTER_OTLP_ENDPOINT. Without that variable,
// tracing is off. A trace server that is down never holds up the service. Call
// flush before exiting.
func Setup(ctx context.Context, service string) (flush func(), err error) {
	otel.SetTextMapPropagator(w3c)
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return func() {}, nil
	}
	exporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, err
	}
	res, err := resource.Merge(resource.Default(),
		resource.NewSchemaless(attribute.String("service.name", service)))
	if err != nil {
		return nil, err
	}
	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter), sdktrace.WithResource(res))
	otel.SetTracerProvider(provider)
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = provider.Shutdown(ctx)
	}, nil
}

// Parent returns ctx's trace context as text, or "" if it has none.
func Parent(ctx context.Context) string {
	c := propagation.MapCarrier{}
	w3c.Inject(ctx, c)
	return c[key]
}

// Start begins a span that continues the trace in parent.
func Start(ctx context.Context, parent, name string, kind trace.SpanKind, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	ctx = w3c.Extract(ctx, propagation.MapCarrier{key: parent})
	return otel.Tracer("jobqueue").Start(ctx, name, trace.WithSpanKind(kind), trace.WithAttributes(attrs...))
}

// End closes a span, marking it failed if err is not nil.
func End(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}
