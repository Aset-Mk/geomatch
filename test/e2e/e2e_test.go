//go:build integration

// Package e2e runs the built matcher and gateway against Kafka, Redis and Postgres in containers
package e2e

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	pb "github.com/Aset-Mk/geomatch/internal/pb/matcherv1"
)

// the same images as in docker-compose.yml
const (
	kafkaImage    = "apache/kafka:4.1.0"
	redisImage    = "redis:8.2.2"
	postgresImage = "postgres:18"
)

var bin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "geomatch-e2e")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for _, name := range []string{"matcher", "gateway"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(dir, name), "../../cmd/"+name)
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		if err := cmd.Run(); err != nil {
			fmt.Fprintln(os.Stderr, "build", name, err)
			os.Exit(1)
		}
	}
	bin = dir
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// freeAddr is a local address nobody listens on right now
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

// startKafka runs a broker on a fixed host port, the broker gives clients the address it advertises and it must be the one they reach
func startKafka(t *testing.T) string {
	t.Helper()
	addr := freeAddr(t)
	_, port, _ := net.SplitHostPort(addr)
	c, err := testcontainers.Run(context.Background(), kafkaImage,
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094",
			"KAFKA_ADVERTISED_LISTENERS":                     "PLAINTEXT://localhost:9092,EXTERNAL://" + addr,
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "PLAINTEXT",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
		}),
		testcontainers.WithExposedPorts("9094/tcp"),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{network.MustParsePort("9094/tcp"): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: port}}}
		}),
		testcontainers.WithWaitStrategy(wait.ForLog("Kafka Server started").WithStartupTimeout(2*time.Minute)),
	)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("kafka: %v", err)
	}
	return addr
}

func startRedis(t *testing.T) string {
	t.Helper()
	c, err := tcredis.Run(context.Background(), redisImage)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("redis: %v", err)
	}
	addr, err := c.Endpoint(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

func startPostgres(t *testing.T) string {
	t.Helper()
	c, err := tcpostgres.Run(context.Background(), postgresImage,
		tcpostgres.WithDatabase("geomatch"), tcpostgres.WithUsername("geomatch"), tcpostgres.WithPassword("geomatch"),
		tcpostgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("postgres: %v", err)
	}
	url, err := c.ConnectionString(context.Background(), "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	return url
}

// service is a running binary, its log goes to the test output when the test fails
type service struct {
	name string
	env  []string
	cmd  *exec.Cmd
	log  string
}

func start(t *testing.T, name string, env ...string) *service {
	t.Helper()
	s := &service{name: name, env: env, log: filepath.Join(t.TempDir(), name+".log")}
	s.run(t)
	t.Cleanup(func() {
		s.kill()
		if t.Failed() {
			b, _ := os.ReadFile(s.log)
			t.Logf("%s log:\n%s", s.name, b)
		}
	})
	return s
}

func (s *service) run(t *testing.T) {
	t.Helper()
	f, err := os.OpenFile(s.log, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	s.cmd = exec.Command(filepath.Join(bin, binOf(s.name)))
	s.cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "METRICS_ADDR="}, s.env...)
	s.cmd.Stdout, s.cmd.Stderr = f, f
	if err := s.cmd.Start(); err != nil {
		t.Fatalf("%s: %v", s.name, err)
	}
}

func binOf(name string) string {
	if name == "gateway" {
		return "gateway"
	}
	return "matcher"
}

func (s *service) kill() {
	if s.cmd != nil && s.cmd.Process != nil {
		_ = s.cmd.Process.Signal(syscall.SIGKILL)
		_ = s.cmd.Wait()
	}
}

// healthy waits until the service at addr answers its health check with serving
func healthy(t *testing.T, s *service, addr string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		probe := exec.Command(filepath.Join(bin, binOf(s.name)), "-health")
		probe.Env = []string{"LISTEN_ADDR=" + addr}
		if probe.Run() == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s at %s is not healthy", s.name, addr)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func dial(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

var pickup = &pb.Point{Lat: 55.75, Lon: 37.62}

const driver = 7

// sendDriver puts the driver next to pickup through the gateway
func sendDriver(t *testing.T, gateway string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := pb.NewMatcherClient(dial(t, gateway)).UpdateDrivers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.UpdateDriversRequest{Updates: []*pb.DriverUpdate{{DriverId: driver, Pos: &pb.Point{Lat: pickup.Lat + 0.001, Lon: pickup.Lon}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		t.Fatal(err)
	}
}

// an order placed on one matcher is offered through Redis to the driver on the other, stored in Postgres and its events reach Kafka in order
func TestOrderThroughEveryPart(t *testing.T) {
	kafka, redis, pg := startKafka(t), startRedis(t), startPostgres(t)

	gw, m0, m1 := freeAddr(t), freeAddr(t), freeAddr(t)
	g := start(t, "gateway", "LISTEN_ADDR="+gw, "KAFKA_BROKERS="+kafka)
	common := []string{"KAFKA_BROKERS=" + kafka, "ASSIGN=true", "REDIS_ADDR=" + redis, "POSTGRES_URL=" + pg, "PEERS=" + m0 + "," + m1, "OFFER_TIMEOUT=5s"}
	a := start(t, "matcher-0", append(common, "LISTEN_ADDR="+m0, "REPLICA=0")...)
	b := start(t, "matcher-1", append(common, "LISTEN_ADDR="+m1, "REPLICA=1")...)
	healthy(t, g, gw)
	healthy(t, a, m0)
	healthy(t, b, m1)

	sendDriver(t, gw)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// the driver is connected to the first matcher only
	first := pb.NewOrdersClient(dial(t, m0))
	offers, err := first.Offers(ctx, &pb.OffersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := offers.Header(); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			off, err := offers.Recv()
			if err != nil {
				return
			}
			_, _ = first.AnswerOffer(ctx, &pb.AnswerOfferRequest{OrderId: off.GetOrderId(), DriverId: off.GetDriverId(), Accept: true})
		}
	}()

	// the position reaches the index through Kafka a moment after the gateway took it
	second := pb.NewOrdersClient(dial(t, m1))
	var resp *pb.CreateOrderResponse
	for {
		resp, err = second.CreateOrder(ctx, &pb.CreateOrderRequest{Pickup: pickup})
		if err != nil {
			t.Fatalf("CreateOrder: %v", err)
		}
		if resp.GetAssigned() {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("no order got the driver")
		case <-time.After(200 * time.Millisecond):
		}
	}
	if resp.GetDriverId() != driver {
		t.Fatalf("order went to driver %d, want %d", resp.GetDriverId(), driver)
	}
	if _, err := first.CompleteOrder(ctx, &pb.CompleteOrderRequest{OrderId: resp.GetOrderId(), DriverId: driver}); err != nil {
		t.Fatalf("CompleteOrder: %v", err)
	}

	conn, err := pgx.Connect(ctx, pg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var status string
	var drv int64
	if err := conn.QueryRow(ctx, "SELECT status, driver_id FROM orders WHERE id = $1", int64(resp.GetOrderId())).Scan(&status, &drv); err != nil {
		t.Fatalf("order in Postgres: %v", err)
	}
	if status != "completed" || drv != driver {
		t.Errorf("order in Postgres is %s with driver %d, want completed with %d", status, drv, driver)
	}

	want := []pb.OrderStatus{pb.OrderStatus_ORDER_STATUS_CREATED, pb.OrderStatus_ORDER_STATUS_ASSIGNED, pb.OrderStatus_ORDER_STATUS_COMPLETED}
	if got := orderEvents(t, ctx, kafka, resp.GetOrderId(), len(want)); !slices.Equal(got, want) {
		t.Errorf("events in Kafka %v, want %v", got, want)
	}
}

// orderEvents reads order-events from the start until n events of the order came
func orderEvents(t *testing.T, ctx context.Context, kafka string, order uint64, n int) []pb.OrderStatus {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(kafka), kgo.ConsumeTopics("order-events"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var got []pb.OrderStatus
	for len(got) < n {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("got %v from Kafka before the deadline", got)
		}
		fs.EachRecord(func(r *kgo.Record) {
			var e pb.OrderEvent
			if proto.Unmarshal(r.Value, &e) == nil && e.GetOrderId() == order {
				got = append(got, e.GetStatus())
			}
		})
	}
	return got
}

// after kill -9 the matcher reads the drivers back from Kafka, the driver sends nothing new
func TestRestartedMatcherKeepsDrivers(t *testing.T) {
	kafka := startKafka(t)
	gw, addr := freeAddr(t), freeAddr(t)
	g := start(t, "gateway", "LISTEN_ADDR="+gw, "KAFKA_BROKERS="+kafka)
	m := start(t, "matcher", "LISTEN_ADDR="+addr, "KAFKA_BROKERS="+kafka, "DRIVER_TTL=1m")
	healthy(t, g, gw)
	healthy(t, m, addr)

	sendDriver(t, gw)
	nearest := func() []*pb.Neighbor {
		resp, err := pb.NewMatcherClient(dial(t, addr)).Nearest(context.Background(), &pb.NearestRequest{Point: pickup, K: 1})
		if err != nil {
			t.Fatalf("Nearest: %v", err)
		}
		return resp.GetNeighbors()
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(nearest()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the driver never reached the index")
		}
		time.Sleep(100 * time.Millisecond)
	}

	m.kill()
	m.run(t)
	healthy(t, m, addr)
	got := nearest()
	if len(got) != 1 || got[0].GetDriverId() != driver {
		t.Fatalf("after the restart Nearest = %v, want driver %d", got, driver)
	}
}
