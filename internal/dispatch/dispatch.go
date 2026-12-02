// Package dispatch offers orders to the nearest free drivers and keeps driver states in Redis
package dispatch

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/redis/rueidis"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Aset-Mk/geomatch/internal/geo"
	"github.com/Aset-Mk/geomatch/internal/index"
	pb "github.com/Aset-Mk/geomatch/internal/pb/matcherv1"
)

// grace keeps an offer in Redis a bit longer than the matcher waits, so the matcher frees the driver itself while it is alive
const grace = time.Second

// subBuffer is how many offers wait for a slow Offers stream before new ones are dropped
const subBuffer = 4096

// offersChannel carries every offer to the drivers connected to any matcher
const offersChannel = "{city}:offers"

// ownerShift puts the number of the matcher that waits for the order in the top byte of the order id
const ownerShift = 56

// Journal keeps orders and their history, the dispatcher writes every change of status there
type Journal interface {
	Create(ctx context.Context, id uint64, p geo.Point) error
	Assign(ctx context.Context, id uint64, driver index.DriverID) error
	Finish(ctx context.Context, id uint64, s pb.OrderStatus) error
	// Complete is true also when the driver already completed the order
	Complete(ctx context.Context, id uint64, driver index.DriverID) (bool, error)
}

// noJournal keeps nothing
type noJournal struct{}

func (noJournal) Create(context.Context, uint64, geo.Point) error                { return nil }
func (noJournal) Assign(context.Context, uint64, index.DriverID) error           { return nil }
func (noJournal) Finish(context.Context, uint64, pb.OrderStatus) error           { return nil }
func (noJournal) Complete(context.Context, uint64, index.DriverID) (bool, error) { return false, nil }

type Config struct {
	Candidates   int           // drivers asked from the index for every offer
	MaxOffers    int           // drivers the order is offered to before it fails
	OfferTimeout time.Duration // how long a driver has to answer
}

// Dispatcher serves the Orders API, the index gives candidates and Redis decides who gets the order
type Dispatcher struct {
	pb.UnimplementedOrdersServer
	idx index.Index
	st  *Store
	j   Journal
	cfg Config

	// set by Join, without it the dispatcher is alone
	self  int
	peers []pb.OrdersClient
	rc    rueidis.Client

	mu     sync.Mutex
	orders map[uint64]*order
	subs   map[chan *pb.Offer]struct{}
}

// order is waited on by its CreateOrder call, which alone changes the state of its driver
type order struct {
	answers chan answer
	done    chan struct{}
}

type answer struct {
	driver index.DriverID
	accept bool
	result chan error
}

var errNotOffered = status.Error(codes.FailedPrecondition, "the offer is not open")

// New serves orders, j may be nil and then orders are kept nowhere
func New(idx index.Index, st *Store, j Journal, cfg Config) *Dispatcher {
	if j == nil {
		j = noJournal{}
	}
	return &Dispatcher{idx: idx, st: st, j: j, cfg: cfg, orders: make(map[uint64]*order), subs: make(map[chan *pb.Offer]struct{})}
}

func (d *Dispatcher) CreateOrder(ctx context.Context, req *pb.CreateOrderRequest) (*pb.CreateOrderResponse, error) {
	p := geo.Point{Lat: req.GetPickup().GetLat(), Lon: req.GetPickup().GetLon()}
	if req.GetPickup() == nil || !p.Valid() {
		return nil, status.Errorf(codes.InvalidArgument, "bad pickup %v", req.GetPickup())
	}
	began := time.Now()

	id, o := d.register()
	defer d.unregister(id, o)
	if err := d.j.Create(ctx, id, p); err != nil {
		return nil, d.failed(err)
	}

	tried := make([]index.DriverID, 0, d.cfg.MaxOffers)
	for range d.cfg.MaxOffers {
		cands, err := d.candidates(ctx, p, tried)
		if err != nil {
			return nil, d.abort(id, err)
		}
		if len(cands) == 0 {
			break
		}
		drv, ok, err := d.st.Offer(ctx, id, cands, d.cfg.OfferTimeout+grace)
		if err != nil {
			return nil, d.abort(id, err)
		}
		if !ok {
			break
		}
		tried = append(tried, drv)
		if err := d.publish(ctx, &pb.Offer{OrderId: id, DriverId: uint64(drv), Pickup: req.GetPickup()}); err != nil {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_, _ = d.st.Release(rctx, id, drv)
			cancel()
			return nil, d.abort(id, err)
		}

		accepted, err := d.wait(ctx, o, id, drv)
		if err != nil {
			return nil, d.abort(id, err)
		}
		if accepted {
			ordersTotal.WithLabelValues("assigned").Inc()
			assignSeconds.Observe(time.Since(began).Seconds())
			return &pb.CreateOrderResponse{OrderId: id, Assigned: true, DriverId: uint64(drv)}, nil
		}
	}
	if err := d.j.Finish(ctx, id, pb.OrderStatus_ORDER_STATUS_NO_DRIVER); err != nil {
		return nil, d.failed(err)
	}
	ordersTotal.WithLabelValues("no_driver").Inc()
	return &pb.CreateOrderResponse{OrderId: id}, nil
}

// wait handles answers of the driver until the offer is accepted, declined or times out
func (d *Dispatcher) wait(ctx context.Context, o *order, id uint64, drv index.DriverID) (accepted bool, err error) {
	ctx, span := tracer.Start(ctx, "wait answer", trace.WithAttributes(attribute.Int64("driver", int64(drv))))
	defer func() {
		span.SetAttributes(attribute.Bool("accepted", accepted))
		end(span, err)
	}()
	timer := time.NewTimer(d.cfg.OfferTimeout)
	defer timer.Stop()
	for {
		select {
		case a := <-o.answers:
			if a.driver != drv {
				a.result <- errNotOffered
				continue
			}
			if a.accept {
				ok, err := d.st.Accept(ctx, id, drv)
				switch {
				case err != nil:
					a.result <- status.Error(codes.Unavailable, "redis")
					return false, err
				case !ok:
					// Redis dropped the offer by its TTL
					a.result <- errNotOffered
					offersTotal.WithLabelValues("expired").Inc()
					return false, nil
				}
				if err := d.j.Assign(ctx, id, drv); err != nil {
					// the order is assigned nowhere but in Redis, so the driver goes back to free
					rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
					_, _ = d.st.Complete(rctx, id, drv)
					cancel()
					a.result <- status.Error(codes.Unavailable, "the order could not be stored")
					return false, err
				}
				a.result <- nil
				offersTotal.WithLabelValues("accepted").Inc()
				return true, nil
			}
			_, err := d.st.Release(ctx, id, drv)
			a.result <- err
			offersTotal.WithLabelValues("declined").Inc()
			return false, err
		case <-timer.C:
			offersTotal.WithLabelValues("timeout").Inc()
			_, err := d.st.Release(ctx, id, drv)
			return false, err
		case <-ctx.Done():
			// the caller is gone, the driver must not stay offered an order nobody waits for
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_, _ = d.st.Release(rctx, id, drv)
			cancel()
			return false, ctx.Err()
		}
	}
}

// AnswerOffer passes the answer on to the matcher that waits for the order
func (d *Dispatcher) AnswerOffer(ctx context.Context, req *pb.AnswerOfferRequest) (*pb.AnswerOfferResponse, error) {
	if owner := int(req.GetOrderId() >> ownerShift); owner != d.self {
		if owner >= len(d.peers) || d.peers[owner] == nil {
			return nil, errNotOffered
		}
		answersForwarded.Inc()
		return d.peers[owner].AnswerOffer(ctx, req)
	}
	d.mu.Lock()
	o := d.orders[req.GetOrderId()]
	d.mu.Unlock()
	if o == nil {
		return nil, errNotOffered
	}
	a := answer{driver: index.DriverID(req.GetDriverId()), accept: req.GetAccept(), result: make(chan error, 1)}
	select {
	case o.answers <- a:
	case <-o.done:
		return nil, errNotOffered
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := <-a.result; err != nil {
		return nil, err
	}
	return &pb.AnswerOfferResponse{}, nil
}

// CompleteOrder frees the driver first, a retry after the journal failed finds the driver free and still completes the order
func (d *Dispatcher) CompleteOrder(ctx context.Context, req *pb.CompleteOrderRequest) (*pb.CompleteOrderResponse, error) {
	id, drv := req.GetOrderId(), index.DriverID(req.GetDriverId())
	freed, err := d.st.Complete(ctx, id, drv)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "redis: %v", err)
	}
	done, err := d.j.Complete(ctx, id, drv)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "postgres: %v", err)
	}
	if !freed && !done {
		return nil, status.Error(codes.FailedPrecondition, "the driver is not on this order")
	}
	return &pb.CompleteOrderResponse{}, nil
}

func (d *Dispatcher) Offers(_ *pb.OffersRequest, stream grpc.ServerStreamingServer[pb.Offer]) error {
	ch := make(chan *pb.Offer, subBuffer)
	d.mu.Lock()
	d.subs[ch] = struct{}{}
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.subs, ch)
		d.mu.Unlock()
	}()
	// the client knows from the headers that offers from now on reach it
	if err := stream.SendHeader(nil); err != nil {
		return err
	}

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case off := <-ch:
			if err := stream.Send(off); err != nil {
				return err
			}
		}
	}
}

// Join makes this dispatcher matcher number self in peers, call it before serving
func (d *Dispatcher) Join(ctx context.Context, self int, peers []pb.OrdersClient, rc rueidis.Client) error {
	if self < 0 || self >= len(peers) || self >= 1<<(64-ownerShift) {
		return errors.New("the matcher number must be below the number of peers and 256")
	}
	wait, err := d.listen(ctx, rc)
	if err != nil {
		return err
	}
	d.self, d.peers, d.rc = self, peers, rc
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case err := <-wait:
				slog.Warn("offers channel lost", "err", err)
			}
			// offers made while the channel is down time out, as with a driver who did not answer
			for {
				if wait, err = d.listen(ctx, rc); err == nil {
					break
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
		}
	}()
	return nil
}

// listen subscribes to the offers channel, the returned channel gets an error when the subscription is gone
func (d *Dispatcher) listen(ctx context.Context, rc rueidis.Client) (<-chan error, error) {
	dc, release := rc.Dedicate()
	wait := dc.SetPubSubHooks(rueidis.PubSubHooks{OnMessage: func(m rueidis.PubSubMessage) {
		var off pb.Offer
		if err := proto.Unmarshal([]byte(m.Message), &off); err == nil {
			d.deliver(&off)
		}
	}})
	if err := dc.Do(ctx, dc.B().Subscribe().Channel(offersChannel).Build()).Error(); err != nil {
		release()
		return nil, err
	}
	lost := make(chan error, 1)
	go func() {
		select {
		case err := <-wait:
			lost <- err
		case <-ctx.Done():
		}
		release()
	}()
	return lost, nil
}

// publish sends the offer to the Offers streams of every matcher
func (d *Dispatcher) publish(ctx context.Context, off *pb.Offer) (err error) {
	ctx, span := tracer.Start(ctx, "publish offer")
	defer func() { end(span, err) }()
	if d.rc == nil {
		d.deliver(off)
		return nil
	}
	b, err := proto.Marshal(off)
	if err != nil {
		return err
	}
	return d.rc.Do(ctx, d.rc.B().Publish().Channel(offersChannel).Message(rueidis.BinaryString(b)).Build()).Error()
}

// deliver sends the offer to every Offers stream here, a stream that is behind loses it and the offer times out
func (d *Dispatcher) deliver(off *pb.Offer) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for ch := range d.subs {
		select {
		case ch <- off:
		default:
			offersDropped.Inc()
		}
	}
}

// candidates are the nearest drivers this order was not offered to yet
func (d *Dispatcher) candidates(ctx context.Context, p geo.Point, tried []index.DriverID) ([]index.DriverID, error) {
	_, span := tracer.Start(ctx, "nearest")
	defer span.End()
	k := d.cfg.Candidates + len(tried)
	var found []index.Neighbor
	if r, ok := d.idx.(interface {
		Search(geo.Point, int) ([]index.Neighbor, error)
	}); ok {
		var err error
		if found, err = r.Search(p, k); err != nil {
			return nil, err
		}
	} else {
		found = d.idx.Nearest(p, k)
	}
	out := make([]index.DriverID, 0, d.cfg.Candidates)
	for _, n := range found {
		if !slices.Contains(tried, n.ID) && len(out) < d.cfg.Candidates {
			out = append(out, n.ID)
		}
	}
	return out, nil
}

func (d *Dispatcher) register() (uint64, *order) {
	o := &order{answers: make(chan answer), done: make(chan struct{})}
	d.mu.Lock()
	defer d.mu.Unlock()
	// the top byte tells which matcher waits for the order
	id := uint64(d.self)<<ownerShift | rand.Uint64()>>(64-ownerShift)
	for d.orders[id] != nil {
		id = uint64(d.self)<<ownerShift | rand.Uint64()>>(64-ownerShift)
	}
	d.orders[id] = o
	return id, o
}

func (d *Dispatcher) unregister(id uint64, o *order) {
	d.mu.Lock()
	delete(d.orders, id)
	d.mu.Unlock()
	close(o.done)
}

// abort records why the order ended without a driver, the caller may be gone, so the record does not wait for it
func (d *Dispatcher) abort(id uint64, err error) error {
	s := pb.OrderStatus_ORDER_STATUS_FAILED
	if canceled(err) {
		s = pb.OrderStatus_ORDER_STATUS_CANCELED
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if jerr := d.j.Finish(ctx, id, s); jerr != nil {
		slog.Warn("order end not stored", "order", id, "status", s.String(), "err", jerr)
	}
	return d.failed(err)
}

func (d *Dispatcher) failed(err error) error {
	if canceled(err) {
		ordersTotal.WithLabelValues("canceled").Inc()
		return status.FromContextError(err).Err()
	}
	ordersTotal.WithLabelValues("error").Inc()
	return status.Errorf(codes.Unavailable, "%v", err)
}

func canceled(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
