package orderdb

import (
	"context"
	"errors"
	"fmt"
	neturl "net/url"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/Aset-Mk/geomatch/internal/geo"
	pb "github.com/Aset-Mk/geomatch/internal/pb/matcherv1"
)

// testURL gives the test its own empty database on the server at POSTGRES_TEST_URL
func testURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("POSTGRES_TEST_URL is not set")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	name := fmt.Sprintf("geomatch_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		_ = admin.Close(ctx)
	})

	u, err := neturl.Parse(url)
	if err != nil {
		t.Fatalf("POSTGRES_TEST_URL: %v", err)
	}
	u.Path = "/" + name
	return u.String()
}

func open(t *testing.T) *DB {
	t.Helper()
	db, err := Open(context.Background(), testURL(t), 8)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(db.Close)
	return db
}

var center = geo.Point{Lat: 55.75, Lon: 37.61}

func outboxLen(t *testing.T, db *DB) int {
	t.Helper()
	var n int
	if err := db.pool.QueryRow(context.Background(), "SELECT count(*) FROM outbox").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestOrderLifecycle(t *testing.T) {
	db := open(t)
	ctx := context.Background()
	const id, drv = 1<<63 + 5, 7

	if err := db.Create(ctx, id, center); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := db.Assign(ctx, id, drv); err != nil {
		t.Fatalf("Assign: %v", err)
	}
	if err := db.Assign(ctx, id, drv+1); !errors.Is(err, ErrNotCreated) {
		t.Errorf("second Assign = %v, want ErrNotCreated", err)
	}
	if err := db.Finish(ctx, id, pb.OrderStatus_ORDER_STATUS_CANCELED); !errors.Is(err, ErrNotCreated) {
		t.Errorf("Finish of an assigned order = %v, want ErrNotCreated", err)
	}
	if ok, err := db.Complete(ctx, id, drv+1); err != nil || ok {
		t.Errorf("Complete by another driver = %v, %v, want false", ok, err)
	}
	for range 2 {
		// the second call is a retry and must not add an event
		if ok, err := db.Complete(ctx, id, drv); err != nil || !ok {
			t.Fatalf("Complete = %v, %v, want true", ok, err)
		}
	}

	h, err := db.History(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var got []pb.OrderStatus
	for _, e := range h {
		got = append(got, e.Status)
		if e.Order != id {
			t.Errorf("event of order %d, want %d", e.Order, uint64(id))
		}
	}
	want := []pb.OrderStatus{pb.OrderStatus_ORDER_STATUS_CREATED, pb.OrderStatus_ORDER_STATUS_ASSIGNED, pb.OrderStatus_ORDER_STATUS_COMPLETED}
	if !slices.Equal(got, want) {
		t.Errorf("history %v, want %v", got, want)
	}
	if h[1].Driver != drv || h[2].Driver != drv {
		t.Errorf("drivers in history %d %d, want %d", h[1].Driver, h[2].Driver, drv)
	}
	if n := outboxLen(t, db); n != 3 {
		t.Errorf("outbox has %d events, want 3", n)
	}
}

// producer remembers what it was given, fail runs after every send
type producer struct {
	mu   sync.Mutex
	sent []*pb.OrderEvent
	recs []*kgo.Record
	fail func()
	wait time.Duration
}

func (p *producer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	time.Sleep(p.wait)
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range rs {
		var e pb.OrderEvent
		if err := proto.Unmarshal(r.Value, &e); err != nil {
			return kgo.ProduceResults{{Record: r, Err: err}}
		}
		p.sent = append(p.sent, &e)
		p.recs = append(p.recs, r)
	}
	if p.fail != nil {
		p.fail()
	}
	return nil
}

func (p *producer) ids() []uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []uint64
	for _, e := range p.sent {
		out = append(out, e.GetEventId())
	}
	return out
}

// createOrders creates n orders with ids from first on
func createOrders(t *testing.T, db *DB, first, n int) {
	t.Helper()
	for i := range n {
		if err := db.Create(context.Background(), uint64(first+i), center); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRelaySendsAgainAfterFailedCommit(t *testing.T) {
	db := open(t)
	createOrders(t, db, 1, 5)

	ctx, cancel := context.WithCancel(context.Background())
	// the matcher dies after Kafka took the batch but before the outbox forgot it
	p := &producer{fail: cancel}
	if _, err := NewRelay(db, p, "order-events", 100, time.Millisecond).Send(ctx); err == nil {
		t.Fatal("Send with a canceled commit returned no error")
	}
	first := p.ids()

	p.fail = nil
	if n, err := NewRelay(db, p, "order-events", 100, time.Millisecond).Send(context.Background()); err != nil || n != 5 {
		t.Fatalf("second Send = %d, %v, want 5 events", n, err)
	}
	all := p.ids()
	if len(first) != 5 || !slices.Equal(all[:5], all[5:]) {
		t.Errorf("sent %v, want the same 5 events twice", all)
	}
	if n := outboxLen(t, db); n != 0 {
		t.Errorf("outbox has %d events after a good send", n)
	}
}

func TestTwoRelaysNeverSendOneEvent(t *testing.T) {
	db := open(t)
	createOrders(t, db, 1, 200)

	p := &producer{wait: 20 * time.Millisecond}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			r := NewRelay(db, p, "order-events", 10, time.Millisecond)
			for {
				n, err := r.Send(context.Background())
				if err != nil {
					t.Errorf("Send: %v", err)
					return
				}
				if n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()

	ids := p.ids()
	seen := make(map[uint64]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			t.Errorf("event %d sent twice", id)
		}
		seen[id] = true
	}
	if len(seen) != 200 {
		t.Errorf("%d events sent, want 200", len(seen))
	}
}

func TestMatchersMigrateTogether(t *testing.T) {
	// one race is often missed, five empty databases catch it
	for range 5 {
		url := testURL(t)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				<-start
				db, err := Open(context.Background(), url, 2)
				if err != nil {
					t.Errorf("Open: %v", err)
					return
				}
				db.Close()
			})
		}
		close(start)
		wg.Wait()
	}
}

func TestOneRelaySendsAtATime(t *testing.T) {
	db := open(t)
	createOrders(t, db, 1, 100)

	ps := []*producer{{wait: 5 * time.Millisecond}, {wait: 5 * time.Millisecond}}
	cancels := make([]context.CancelFunc, len(ps))
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	for i, p := range ps {
		ctx, cancel := context.WithCancel(context.Background())
		cancels[i] = cancel
		t.Cleanup(cancel)
		wg.Go(func() { NewRelay(db, p, "order-events", 10, time.Millisecond).Run(ctx) })
	}
	sent := func() (a, b int) { return len(ps[0].ids()), len(ps[1].ids()) }
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				a, b := sent()
				t.Fatalf("%s, relays sent %d and %d", what, a, b)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	waitFor("the outbox is not sent", func() bool { a, b := sent(); return a+b == 100 })
	a, b := sent()
	if a != 0 && b != 0 {
		t.Fatalf("both relays sent, %d and %d", a, b)
	}
	leader, other := 0, 1
	if b > 0 {
		leader, other = 1, 0
	}

	// the leader stops, the other relay takes the lock and sends what comes next
	cancels[leader]()
	createOrders(t, db, 1000, 50)
	waitFor("the other relay did not take over", func() bool { return len(ps[other].ids()) == 50 })
	if n := len(ps[leader].ids()); n != 100 {
		t.Errorf("the stopped relay sent %d events, want 100", n)
	}
}
