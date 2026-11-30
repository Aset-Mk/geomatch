package orderdb

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	dbSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "geomatch_db_seconds",
		Help:    "Time of one order change in Postgres by op: create, assign, finish, complete",
		Buckets: []float64{100e-6, 250e-6, 500e-6, 1e-3, 2.5e-3, 5e-3, 10e-3, 25e-3, 50e-3, 100e-3, 250e-3, 1},
	}, []string{"op"})

	outboxSent = promauto.NewCounter(prometheus.CounterOpts{
		Name: "geomatch_outbox_sent_total",
		Help: "Order events sent from the outbox to Kafka",
	})

	outboxErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "geomatch_outbox_errors_total",
		Help: "Outbox batches that failed and will be sent again",
	})

	outboxLeader = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "geomatch_outbox_leader",
		Help: "1 while this matcher holds the lock and sends the outbox",
	})

	outboxLag = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "geomatch_outbox_lag_seconds",
		Help:    "Time from an order change in Postgres to its event acked by Kafka",
		Buckets: []float64{1e-3, 2.5e-3, 5e-3, 10e-3, 25e-3, 50e-3, 100e-3, 250e-3, 500e-3, 1, 2.5, 5, 10, 30},
	})
)

func observe(op string, began time.Time) {
	dbSeconds.WithLabelValues(op).Observe(time.Since(began).Seconds())
}
