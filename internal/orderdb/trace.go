package orderdb

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var tracer = otel.Tracer("github.com/Aset-Mk/geomatch/internal/orderdb")

// track times one order change and keeps it in a span, end takes the error of the change
func track(ctx context.Context, op string) (context.Context, func(error)) {
	began := time.Now()
	ctx, span := tracer.Start(ctx, "postgres "+op)
	return ctx, func(err error) {
		observe(op, began)
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
}

// traceOf is the traceparent of the span in ctx, nil when the request is not traced
func traceOf(ctx context.Context) *string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsSampled() {
		return nil
	}
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, c)
	tp := c["traceparent"]
	return &tp
}
