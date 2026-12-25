// Package testkafka gives each test its own Kafka topic and worker group.
package testkafka

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
)

// Image matches the version used by compose.yaml.
const Image = "apache/kafka:4.4.0"

var (
	once     sync.Once
	broker   string
	startErr error
	counter  atomic.Int64
)

// env runs one broker that is also its own controller. The image ignores its
// built-in defaults once any setting is given, so all of them are listed.
func env(port int) map[string]string {
	return map[string]string{
		"KAFKA_NODE_ID":                                  "1",
		"KAFKA_PROCESS_ROLES":                            "broker,controller",
		"KAFKA_LISTENERS":                                fmt.Sprintf("PLAINTEXT://:%d,CONTROLLER://:9093", port),
		"KAFKA_ADVERTISED_LISTENERS":                     fmt.Sprintf("PLAINTEXT://127.0.0.1:%d", port),
		"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
		"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
		"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
		"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
		"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
		"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
		"KAFKA_HEAP_OPTS":                                "-Xms256m -Xmx512m",
	}
}

// start runs one broker per test binary. Clients connect to the address the
// broker advertises, so its port must be known before it starts.
func start() {
	ctx := context.Background()
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		startErr = err
		return
	}
	port := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()
	inside := fmt.Sprintf("%d/tcp", port)
	_, startErr = testcontainers.Run(ctx, Image,
		testcontainers.WithEnv(env(port)),
		testcontainers.WithExposedPorts(inside),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.PortBindings = network.PortMap{
				network.MustParsePort(inside): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: strconv.Itoa(port)}},
			}
		}),
		testcontainers.WithWaitStrategy(wait.ForLog("Kafka Server started").WithStartupTimeout(time.Minute)))
	broker = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

// New returns a config for a topic and group that no other test uses. The
// topics do not exist yet.
func New(t *testing.T) queue.Config {
	t.Helper()
	once.Do(start)
	if startErr != nil {
		t.Fatalf("start Kafka (is Docker running?): %v", startErr)
	}
	n := counter.Add(1)
	return queue.Config{Brokers: []string{broker}, Topic: fmt.Sprintf("jobs-%d", n), Group: fmt.Sprintf("workers-%d", n), Replicas: 1}
}

// WithTopic is New, with the topics created.
func WithTopic(t *testing.T) queue.Config {
	t.Helper()
	cfg := New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := queue.EnsureTopics(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}
