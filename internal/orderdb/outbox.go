package orderdb

import (
	"context"
	"encoding/binary"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	pb "github.com/Aset-Mk/geomatch/internal/pb/matcherv1"
)

// EventsKeep is how long the order-events topic keeps records
const EventsKeep = 7 * 24 * time.Hour

// Producer sends records and waits for Kafka to ack them, *kgo.Client is one
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Relay moves events from the outbox to Kafka, an event can reach Kafka twice but is never lost
type Relay struct {
	db    *DB
	kafka Producer
	topic string
	batch int
	poll  time.Duration
}

func NewRelay(db *DB, kafka Producer, topic string, batch int, poll time.Duration) *Relay {
	return &Relay{db: db, kafka: kafka, topic: topic, batch: batch, poll: poll}
}

// relayLock is held by the only relay that sends, so events of an order stay in order
const relayLock = 4_200_001

// Run sends events until ctx is done, while another relay holds the lock it waits
func (r *Relay) Run(ctx context.Context) {
	for {
		if err := r.lead(ctx); err != nil && ctx.Err() == nil {
			outboxErrors.Inc()
			slog.Warn("outbox", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// lead waits for the lock and sends while it holds it, it waits poll only when the outbox has less than a batch
func (r *Relay) lead(ctx context.Context) error {
	c, err := r.db.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// the lock belongs to the session, so the connection is closed instead of going back to the pool with it
	conn := c.Hijack()
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	for {
		var ok bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", relayLock).Scan(&ok); err != nil {
			return err
		}
		if ok {
			break
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	outboxLeader.Set(1)
	defer outboxLeader.Set(0)

	checked := time.Now()
	for {
		n, err := r.Send(ctx)
		if err != nil && ctx.Err() == nil {
			outboxErrors.Inc()
			slog.Warn("outbox", "err", err)
		}
		// a lost session lost the lock too, and another relay may be sending already
		if time.Since(checked) > time.Second {
			if err := conn.Ping(ctx); err != nil {
				return err
			}
			checked = time.Now()
		}
		if n == r.batch && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(r.poll):
		}
	}
}

// the batch stays locked until the transaction ends, so another relay skips it instead of sending it twice
// the ids come from the outbox first, with a join the planner read the whole history, which only grows
const takeSQL = `
SELECT id, order_id, status, coalesce(driver_id, 0), at, coalesce(trace, '')
FROM order_events
WHERE id = ANY (ARRAY (SELECT event_id FROM outbox ORDER BY event_id LIMIT $1 FOR UPDATE SKIP LOCKED))
ORDER BY id`

// Send moves one batch and returns how many events it sent
func (r *Relay) Send(ctx context.Context) (int, error) {
	tx, err := r.db.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	// a rollback after Commit does nothing
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	rows, err := tx.Query(ctx, takeSQL, r.batch)
	if err != nil {
		return 0, err
	}
	events, err := pgx.CollectRows(rows, scanEvent)
	if err != nil || len(events) == 0 {
		return 0, err
	}

	recs := make([]*kgo.Record, len(events))
	ids := make([]int64, len(events))
	var spans []trace.Span
	for i, e := range events {
		v, err := proto.Marshal(&pb.OrderEvent{EventId: e.ID, OrderId: e.Order, Status: e.Status, DriverId: e.Driver, AtUnixMicro: e.At.UnixMicro()})
		if err != nil {
			return 0, err
		}
		// one order goes to one partition, so its events stay in order
		recs[i] = &kgo.Record{Topic: r.topic, Key: binary.BigEndian.AppendUint64(nil, e.Order), Value: v}
		ids[i] = int64(e.ID)
		if e.Trace != "" {
			spans = append(spans, carry(recs[i], e))
		}
	}
	err = r.kafka.ProduceSync(ctx, recs...).FirstErr()
	for _, s := range spans {
		if err != nil {
			s.SetStatus(codes.Error, err.Error())
		}
		s.End()
	}
	if err != nil {
		return 0, err
	}

	// if the delete or the commit fails, the events stay in the outbox and go to Kafka again
	if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE event_id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	now := time.Now()
	for _, e := range events {
		outboxLag.Observe(now.Sub(e.At).Seconds())
	}
	outboxSent.Add(float64(len(events)))
	return len(events), nil
}

// carry continues the trace of the event in a span that lasts from the change in Postgres until Kafka has the record, its context goes in the headers
func carry(rec *kgo.Record, e Event) trace.Span {
	parent := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": e.Trace})
	ctx, span := tracer.Start(parent, "outbox send", trace.WithSpanKind(trace.SpanKindProducer), trace.WithTimestamp(e.At),
		trace.WithAttributes(attribute.String("messaging.destination.name", rec.Topic), attribute.String("order.status", e.Status.String())))
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, c)
	for k, v := range c {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return span
}
