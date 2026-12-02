// Package orderdb keeps orders and their history in Postgres and writes every change to the outbox in the same statement
package orderdb

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/Aset-Mk/geomatch/internal/geo"
	"github.com/Aset-Mk/geomatch/internal/index"
	pb "github.com/Aset-Mk/geomatch/internal/pb/matcherv1"
)

//go:embed migrations/*.sql
var migrations embed.FS

var statusName = map[pb.OrderStatus]string{
	pb.OrderStatus_ORDER_STATUS_CREATED:   "created",
	pb.OrderStatus_ORDER_STATUS_ASSIGNED:  "assigned",
	pb.OrderStatus_ORDER_STATUS_NO_DRIVER: "no_driver",
	pb.OrderStatus_ORDER_STATUS_CANCELED:  "canceled",
	pb.OrderStatus_ORDER_STATUS_FAILED:    "failed",
	pb.OrderStatus_ORDER_STATUS_COMPLETED: "completed",
}

var statusOf = func() map[string]pb.OrderStatus {
	m := make(map[string]pb.OrderStatus, len(statusName))
	for s, n := range statusName {
		m[n] = s
	}
	return m
}()

// ErrNotCreated means the order is not in the status the change expects
var ErrNotCreated = errors.New("the order is not waiting for a driver")

// DB is the order store
type DB struct {
	pool *pgxpool.Pool
}

// Open connects with at most conns connections and brings the schema up to date
func Open(ctx context.Context, url string, conns int32) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = conns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &DB{pool: pool}, nil
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sqlDB.Close() }()
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	// matchers that start together wait for each other instead of applying one migration twice
	// the lock is tried every second for 5 minutes, by default every 5 seconds
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 300))
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, sqlDB, files, goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}
	_, err = p.Up(ctx)
	return err
}

func (db *DB) Close() { db.pool.Close() }

// each change is one statement, the order, its history row and the outbox row are written together or not at all

const createSQL = `
WITH o AS (
  INSERT INTO orders (id, pickup_lat, pickup_lon, status, created_at, updated_at)
  VALUES ($1, $2, $3, 'created', now(), now())
), e AS (
  INSERT INTO order_events (order_id, status, at, trace) VALUES ($1, 'created', now(), $4) RETURNING id
)
INSERT INTO outbox SELECT id FROM e`

// Create stores a new order
func (db *DB) Create(ctx context.Context, id uint64, p geo.Point) error {
	ctx, end := track(ctx, "create")
	_, err := db.pool.Exec(ctx, createSQL, int64(id), p.Lat, p.Lon, traceOf(ctx))
	end(err)
	return err
}

const assignSQL = `
WITH o AS (
  UPDATE orders SET status = 'assigned', driver_id = $2, updated_at = now()
  WHERE id = $1 AND status = 'created' RETURNING id
), e AS (
  INSERT INTO order_events (order_id, status, driver_id, at, trace) SELECT id, 'assigned', $2, now(), $3 FROM o RETURNING id
)
INSERT INTO outbox SELECT id FROM e`

// Assign records the driver who accepted the order
func (db *DB) Assign(ctx context.Context, id uint64, driver index.DriverID) error {
	ctx, end := track(ctx, "assign")
	tag, err := db.pool.Exec(ctx, assignSQL, int64(id), int64(driver), traceOf(ctx))
	if err == nil && tag.RowsAffected() == 0 {
		err = ErrNotCreated
	}
	end(err)
	return err
}

const finishSQL = `
WITH o AS (
  UPDATE orders SET status = $2, updated_at = now()
  WHERE id = $1 AND status = 'created' RETURNING id
), e AS (
  INSERT INTO order_events (order_id, status, at, trace) SELECT id, $2, now(), $3 FROM o RETURNING id
)
INSERT INTO outbox SELECT id FROM e`

// Finish ends an order that got no driver with no_driver, canceled or failed
func (db *DB) Finish(ctx context.Context, id uint64, s pb.OrderStatus) error {
	ctx, end := track(ctx, "finish")
	tag, err := db.pool.Exec(ctx, finishSQL, int64(id), statusName[s], traceOf(ctx))
	if err == nil && tag.RowsAffected() == 0 {
		err = ErrNotCreated
	}
	end(err)
	return err
}

const completeSQL = `
WITH o AS (
  UPDATE orders SET status = 'completed', updated_at = now()
  WHERE id = $1 AND driver_id = $2 AND status = 'assigned' RETURNING id
), e AS (
  INSERT INTO order_events (order_id, status, driver_id, at, trace) SELECT id, 'completed', $2, now(), $3 FROM o RETURNING id
), x AS (
  INSERT INTO outbox SELECT id FROM e
)
SELECT EXISTS (SELECT 1 FROM o)
    OR EXISTS (SELECT 1 FROM orders WHERE id = $1 AND driver_id = $2 AND status = 'completed')`

// Complete ends the ride, true also when this driver already completed it, so a retry succeeds
func (db *DB) Complete(ctx context.Context, id uint64, driver index.DriverID) (bool, error) {
	ctx, end := track(ctx, "complete")
	var ok bool
	err := db.pool.QueryRow(ctx, completeSQL, int64(id), int64(driver), traceOf(ctx)).Scan(&ok)
	end(err)
	return ok, err
}

// Event is one row of the order history
type Event struct {
	ID     uint64
	Order  uint64
	Status pb.OrderStatus
	Driver uint64
	At     time.Time
	Trace  string // traceparent of the request that made the event, empty when it was not traced
}

// History returns the events of the order, oldest first
func (db *DB) History(ctx context.Context, id uint64) ([]Event, error) {
	rows, err := db.pool.Query(ctx, `SELECT id, order_id, status, coalesce(driver_id, 0), at, coalesce(trace, '') FROM order_events WHERE order_id = $1 ORDER BY id`, int64(id))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanEvent)
}

func scanEvent(row pgx.CollectableRow) (Event, error) {
	var (
		e            Event
		id, ord, drv int64
		status       string
	)
	if err := row.Scan(&id, &ord, &status, &drv, &e.At, &e.Trace); err != nil {
		return Event{}, err
	}
	e.ID, e.Order, e.Driver, e.Status = uint64(id), uint64(ord), uint64(drv), statusOf[status]
	return e, nil
}
