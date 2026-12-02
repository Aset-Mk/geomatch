package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/rueidis"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/Aset-Mk/geomatch/internal/config"
	"github.com/Aset-Mk/geomatch/internal/dispatch"
	"github.com/Aset-Mk/geomatch/internal/feed"
	"github.com/Aset-Mk/geomatch/internal/index"
	"github.com/Aset-Mk/geomatch/internal/logging"
	"github.com/Aset-Mk/geomatch/internal/orderdb"
	pb "github.com/Aset-Mk/geomatch/internal/pb/matcherv1"
	"github.com/Aset-Mk/geomatch/internal/redisindex"
	"github.com/Aset-Mk/geomatch/internal/serve"
	"github.com/Aset-Mk/geomatch/internal/server"
	"github.com/Aset-Mk/geomatch/internal/sim"
	"github.com/Aset-Mk/geomatch/internal/tracing"
)

func main() {
	probe := flag.Bool("health", false, "ask a running matcher for its health and exit")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		slog.Error("invalid config", "err", err)
		os.Exit(1)
	}

	logger := logging.New(cfg.LogLevel)
	slog.SetDefault(logger)

	mcfg, err := loadMatcherConfig()
	if err != nil {
		slog.Error("invalid matcher config", "err", err)
		os.Exit(1)
	}

	if *probe {
		if err := serve.Check(mcfg.ListenAddr); err != nil {
			slog.Error("health", "err", err)
			os.Exit(1)
		}
		return
	}

	lis, err := net.Listen("tcp", mcfg.ListenAddr)
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	service := "matcher"
	if len(mcfg.Peers) > 0 {
		service = fmt.Sprintf("matcher-%d", mcfg.Replica)
	}
	stopTracing, err := tracing.Start(ctx, service, cfg.TraceAddr, cfg.TraceSample)
	if err != nil {
		slog.Error("tracing", "err", err)
		os.Exit(1)
	}
	defer stopTracing()

	slog.Info("matcher started", "addr", lis.Addr().String(), "metrics_addr", mcfg.MetricsAddr, "index", mcfg.Index, "cell_size", mcfg.CellSize, "driver_ttl", mcfg.DriverTTL.String(), "assign", mcfg.Assign, "candidates", mcfg.Candidates, "max_offers", mcfg.MaxOffers, "offer_timeout", mcfg.OfferTimeout.String(), "postgres", mcfg.PostgresURL != "", "replica", mcfg.Replica, "peers", mcfg.Peers, "max_conns", mcfg.MaxConns, "kafka_brokers", mcfg.KafkaBrokers, "kafka_topic", mcfg.KafkaTopic)
	if err := run(ctx, lis, mcfg); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}
	slog.Info("matcher stopped")
}

// run serves on lis until ctx is done, then lets open requests finish
func run(ctx context.Context, lis net.Listener, cfg matcherConfig) error {
	b := sim.CityBounds
	var idx index.Index = index.NewGrid(cfg.CellSize, (b.Min.Lat+b.Max.Lat)/2)
	if cfg.Index == "redis" {
		rdb, closeRedis, err := redisindex.Open(cfg.RedisAddr, "drivers", cfg.RedisRadius)
		if err != nil {
			return fmt.Errorf("redis: %w", err)
		}
		defer closeRedis()
		idx = rdb
	}
	m := server.New(idx)

	svc := serve.New(cfg.Config)
	pb.RegisterMatcherServer(svc.GRPC, m)
	if cfg.Assign {
		rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{cfg.RedisAddr}, DisableCache: true})
		if err != nil {
			return fmt.Errorf("redis: %w", err)
		}
		defer rc.Close()
		var j dispatch.Journal
		if cfg.PostgresURL != "" {
			db, err := orderdb.Open(ctx, cfg.PostgresURL, cfg.PostgresConns)
			if err != nil {
				return fmt.Errorf("postgres: %w", err)
			}
			defer db.Close()
			j = db
			if len(cfg.KafkaBrokers) == 0 {
				slog.Warn("no KAFKA_BROKERS, order events stay in the outbox")
			} else {
				stopRelay, err := relay(ctx, db, cfg)
				if err != nil {
					return err
				}
				defer stopRelay()
			}
		}
		st := dispatch.NewStore(rc)
		d := dispatch.New(idx, st, j, dispatch.Config{Candidates: cfg.Candidates, MaxOffers: cfg.MaxOffers, OfferTimeout: cfg.OfferTimeout})
		if len(cfg.Peers) > 0 {
			peers, closePeers, err := dialPeers(cfg)
			if err != nil {
				return err
			}
			defer closePeers()
			if err := d.Join(ctx, cfg.Replica, peers, rc); err != nil {
				return fmt.Errorf("redis: %w", err)
			}
		}
		pb.RegisterOrdersServer(svc.GRPC, d)
	}

	// a broken Kafka stops the matcher as a signal does
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	go func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if n := m.DropSilent(time.Now().Add(-cfg.DriverTTL)); n > 0 {
					slog.Info("silent drivers removed", "count", n)
				}
			}
		}
	}()

	if len(cfg.KafkaBrokers) > 0 {
		// orders wait until the index holds every driver that was on the line before the start
		svc.Health.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
		began := time.Now()
		ready := func() {
			slog.Info("index caught up with kafka", "took", time.Since(began).String())
			svc.Health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
		}
		go func() {
			if err := follow(ctx, m, cfg, ready); err != nil {
				cancel(fmt.Errorf("kafka: %w", err))
			}
		}()
	}

	if err := svc.Run(ctx, lis); err != nil {
		return err
	}
	if err := context.Cause(ctx); !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// dialPeers connects to the other matchers, the client of this one stays nil
func dialPeers(cfg matcherConfig) ([]pb.OrdersClient, func(), error) {
	peers := make([]pb.OrdersClient, len(cfg.Peers))
	var conns []*grpc.ClientConn
	closeAll := func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}
	for i, addr := range cfg.Peers {
		if i == cfg.Replica {
			continue
		}
		c, err := grpc.NewClient(addr, append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, tracing.DialOptions()...)...)
		if err != nil {
			closeAll()
			return nil, nil, fmt.Errorf("peer %s: %w", addr, err)
		}
		conns = append(conns, c)
		peers[i] = pb.NewOrdersClient(c)
	}
	return peers, closeAll, nil
}

// relay sends order events from the outbox to Kafka until the returned stop is called
func relay(ctx context.Context, db *orderdb.DB, cfg matcherConfig) (stop func(), err error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.KafkaBrokers...))
	if err != nil {
		return nil, fmt.Errorf("kafka: %w", err)
	}
	if err := feed.EnsureTopic(ctx, cl, cfg.OrderTopic, cfg.KafkaPartitions, orderdb.EventsKeep); err != nil {
		cl.Close()
		return nil, fmt.Errorf("kafka: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		orderdb.NewRelay(db, cl, cfg.OrderTopic, cfg.OutboxBatch, cfg.OutboxPoll).Run(ctx)
	}()
	return func() {
		cancel()
		<-done
		cl.Close()
	}, nil
}

// follow creates the topic if the matcher is the first to start, then reads it
func follow(ctx context.Context, m *server.Server, cfg matcherConfig, ready func()) error {
	opts := []kgo.Opt{kgo.SeedBrokers(cfg.KafkaBrokers...)}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	err = feed.EnsureTopic(ctx, cl, cfg.KafkaTopic, cfg.KafkaPartitions, feed.PositionsKeep)
	cl.Close()
	if err != nil {
		return err
	}
	return m.Follow(ctx, cfg.KafkaTopic, cfg.DriverTTL, ready, opts...)
}
