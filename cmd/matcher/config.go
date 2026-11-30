package main

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/Aset-Mk/geomatch/internal/config"
	"github.com/Aset-Mk/geomatch/internal/serve"
)

type matcherConfig struct {
	ListenAddr    string
	Index         string  // grid or redis
	CellSize      float64 // grid cell side, meters
	RedisAddr     string
	RedisRadius   float64       // meters, a search widens from it until k drivers are found
	DriverTTL     time.Duration // a driver silent for longer is removed
	Assign        bool          // serve the Orders API, driver states live in Redis at RedisAddr
	Candidates    int
	MaxOffers     int
	OfferTimeout  time.Duration
	Replica       int      // number of this matcher in Peers
	Peers         []string // Orders API addresses of every matcher by number, empty runs the matcher alone
	PostgresURL   string   // empty keeps orders nowhere
	PostgresConns int32
	KafkaBrokers  []string // empty takes driver positions only over gRPC and leaves order events in the outbox
	KafkaTopic    string
	OrderTopic    string
	OutboxBatch   int
	OutboxPoll    time.Duration // how long the relay waits when the outbox had less than a batch
	// partitions of a topic the matcher creates, a topic that exists keeps its own
	KafkaPartitions int32
	serve.Config
}

func loadMatcherConfig() (matcherConfig, error) {
	var errs []error
	cfg := matcherConfig{
		ListenAddr:      config.Env("LISTEN_ADDR", ":50051", config.String, &errs),
		Index:           config.Env("INDEX", "grid", config.String, &errs),
		CellSize:        config.Env("CELL_SIZE", 200.0, config.Float, &errs),
		RedisAddr:       config.Env("REDIS_ADDR", "localhost:6379", config.String, &errs),
		RedisRadius:     config.Env("REDIS_RADIUS", 250.0, config.Float, &errs),
		DriverTTL:       config.Env("DRIVER_TTL", 10*time.Second, time.ParseDuration, &errs),
		Assign:          config.Env("ASSIGN", false, strconv.ParseBool, &errs),
		Candidates:      config.Env("CANDIDATES", 10, strconv.Atoi, &errs),
		MaxOffers:       config.Env("MAX_OFFERS", 3, strconv.Atoi, &errs),
		OfferTimeout:    config.Env("OFFER_TIMEOUT", 10*time.Second, time.ParseDuration, &errs),
		Replica:         config.Env("REPLICA", 0, strconv.Atoi, &errs),
		Peers:           config.Env("PEERS", nil, config.List, &errs),
		PostgresURL:     config.Env("POSTGRES_URL", "", config.String, &errs),
		PostgresConns:   config.Env("POSTGRES_CONNS", int32(32), config.Int32, &errs),
		KafkaBrokers:    config.Env("KAFKA_BROKERS", nil, config.List, &errs),
		KafkaTopic:      config.Env("KAFKA_TOPIC", "driver-positions", config.String, &errs),
		OrderTopic:      config.Env("ORDER_TOPIC", "order-events", config.String, &errs),
		OutboxBatch:     config.Env("OUTBOX_BATCH", 1000, strconv.Atoi, &errs),
		OutboxPoll:      config.Env("OUTBOX_POLL", 10*time.Millisecond, time.ParseDuration, &errs),
		KafkaPartitions: config.Env("KAFKA_PARTITIONS", int32(8), config.Int32, &errs),
		Config: serve.Config{
			ShutdownTimeout: config.Env("SHUTDOWN_TIMEOUT", 5*time.Second, time.ParseDuration, &errs),
			MaxConns:        config.Env("MAX_CONNS", 150000, strconv.Atoi, &errs),
			MetricsAddr:     config.Env("METRICS_ADDR", ":2112", config.String, &errs),
		},
	}

	if cfg.Index != "grid" && cfg.Index != "redis" {
		errs = append(errs, fmt.Errorf("INDEX must be grid or redis, got %q", cfg.Index))
	}
	if cfg.RedisRadius <= 0 {
		errs = append(errs, errors.New("REDIS_RADIUS must be > 0"))
	}
	if cfg.Candidates <= 0 || cfg.MaxOffers <= 0 {
		errs = append(errs, errors.New("CANDIDATES and MAX_OFFERS must be > 0"))
	}
	if cfg.OfferTimeout <= 0 {
		errs = append(errs, errors.New("OFFER_TIMEOUT must be > 0"))
	}
	if cfg.CellSize <= 0 {
		errs = append(errs, errors.New("CELL_SIZE must be > 0"))
	}
	if cfg.DriverTTL <= 0 {
		errs = append(errs, errors.New("DRIVER_TTL must be > 0"))
	}
	if len(cfg.Peers) > 0 && !cfg.Assign {
		errs = append(errs, errors.New("PEERS needs ASSIGN"))
	}
	if cfg.Replica < 0 || len(cfg.Peers) > 0 && cfg.Replica >= len(cfg.Peers) || cfg.Replica > 255 {
		errs = append(errs, errors.New("REPLICA must be a number in PEERS and below 256"))
	}
	if cfg.PostgresURL != "" && !cfg.Assign {
		errs = append(errs, errors.New("POSTGRES_URL needs ASSIGN"))
	}
	if cfg.PostgresConns <= 0 || cfg.OutboxBatch <= 0 || cfg.OutboxPoll <= 0 {
		errs = append(errs, errors.New("POSTGRES_CONNS, OUTBOX_BATCH and OUTBOX_POLL must be > 0"))
	}
	if cfg.KafkaPartitions <= 0 {
		errs = append(errs, errors.New("KAFKA_PARTITIONS must be > 0"))
	}
	if cfg.ShutdownTimeout <= 0 {
		errs = append(errs, errors.New("SHUTDOWN_TIMEOUT must be > 0"))
	}
	if cfg.MaxConns <= 0 {
		errs = append(errs, errors.New("MAX_CONNS must be > 0"))
	}
	return cfg, errors.Join(errs...)
}
