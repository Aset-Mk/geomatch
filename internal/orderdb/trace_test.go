package orderdb

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// the global provider takes only the first one set, so every test shares it
var recorded = sync.OnceValues(func() (*tracetest.SpanRecorder, trace.TracerProvider) {
	rec := tracetest.NewSpanRecorder()
	// as in the matcher, a span is kept only when the caller sent a kept trace
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.NeverSample())))
	otel.SetTracerProvider(tp)
	return rec, tp
})

// the trace of the request that created the order reaches Kafka, an untraced order sends no headers
func TestTraceGoesThroughOutbox(t *testing.T) {
	rec, tp := recorded()

	db := open(t)
	caller := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled, Remote: true})
	ctx, req := tp.Tracer("test").Start(trace.ContextWithRemoteSpanContext(context.Background(), caller), "request")
	if err := db.Create(ctx, 1, center); err != nil {
		t.Fatal(err)
	}
	req.End()
	createOrders(t, db, 2, 1)

	p := &producer{}
	if n, err := NewRelay(db, p, "order-events", 100, time.Millisecond).Send(context.Background()); err != nil || n != 2 {
		t.Fatalf("Send = %d, %v, want 2 events", n, err)
	}

	var sent trace.SpanContext
	for i, r := range p.recs {
		c := propagation.MapCarrier{}
		for _, h := range r.Headers {
			c[h.Key] = string(h.Value)
		}
		sc := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), c))
		switch p.sent[i].GetOrderId() {
		case 1:
			sent = sc
		case 2:
			if sc.IsValid() {
				t.Errorf("untraced order went to Kafka with trace %s", sc.TraceID())
			}
		}
	}
	if sent.TraceID() != req.SpanContext().TraceID() {
		t.Fatalf("record trace %s, want %s", sent.TraceID(), req.SpanContext().TraceID())
	}
	for _, s := range rec.Ended() {
		if s.SpanContext().SpanID() == sent.SpanID() && s.Name() == "outbox send" {
			return
		}
	}
	t.Error("no ended outbox send span is the parent in the record headers")
}
