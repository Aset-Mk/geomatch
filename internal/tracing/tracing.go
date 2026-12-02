// Package tracing sends spans over OTLP, until Start is called with an address it does nothing
package tracing

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

var on bool

// Start sends spans of service to the OTLP collector at addr, sample is the share of new traces kept
func Start(ctx context.Context, service, addr string, sample float64) (stop func(), err error) {
	if addr == "" {
		return func() {}, nil
	}
	exp, err := otlptracegrpc.New(ctx, otlptracegrpc.WithEndpoint(addr), otlptracegrpc.WithInsecure())
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
		// a request that came with a trace follows the decision of the caller
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sample))),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	on = true
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tp.Shutdown(ctx)
	}, nil
}

// streams live as long as a connection, a span over them tells nothing
func traced(info *stats.RPCTagInfo) bool {
	m := info.FullMethodName
	return !strings.HasSuffix(m, "/UpdateDrivers") && !strings.HasSuffix(m, "/Offers") && !strings.HasPrefix(m, "/grpc.health.")
}

// ServerOptions trace incoming calls once Start has run
func ServerOptions() []grpc.ServerOption {
	if !on {
		return nil
	}
	return []grpc.ServerOption{grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithFilter(traced)))}
}

// DialOptions trace outgoing calls once Start has run
func DialOptions() []grpc.DialOption {
	if !on {
		return nil
	}
	return []grpc.DialOption{grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithFilter(traced)))}
}
