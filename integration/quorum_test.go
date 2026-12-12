//go:build integration

package integration

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/probe"
	"context"
	"encoding/json"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func ha(t *testing.T, args ...string) string {
	t.Helper()
	path, err := filepath.Abs("../compose.ha.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("docker", append([]string{"compose", "-f", path}, args...)...)
	b, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("quorum fixture %v: %v\n%s", args, err, b)
	}
	return string(b)
}
func TestKafkaQuorumAndPersistentRecreation(t *testing.T) {
	if os.Getenv("APEX_HA_TESTS") != "1" {
		t.Skip("set APEX_HA_TESTS=1 for three-broker fixture")
	}
	e := probe.Event("demo", "quorum")
	topic := "apex.quorum." + e.Event.ID
	ha(t, "exec", "-T", "broker1", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "broker1:9092", "--create", "--topic", topic, "--replica-assignment", "1:2:3", "--config", "min.insync.replicas=2", "--config", "unclean.leader.election.enable=false")
	cl, err := kgo.NewClient(kgo.SeedBrokers("localhost:19093", "localhost:19094", "localhost:19095"), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RecordDeliveryTimeout(8*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	values := [][]byte{}
	publish := func(n int) error {
		e.Event.ID = fmt.Sprintf("quorum-%s-%d", topic, n)
		b, _ := json.Marshal(event.Wrap(e, time.Now()))
		if n < 2 {
			values = append(values, b)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return (kafka.Publisher{Client: cl}).Publish(ctx, topic, nil, b)
	}
	if err = publish(0); err != nil {
		t.Fatal(err)
	}
	ha(t, "stop", "broker1")
	stopped := true
	defer func() {
		if stopped {
			ha(t, "up", "-d", "broker1", "broker2")
		}
	}()
	if err = publish(1); err != nil {
		t.Fatal("RF3/ISR2 did not survive one broker loss", err)
	}
	ha(t, "stop", "broker2")
	if err = publish(2); err == nil {
		t.Fatal("false durability acknowledgement without ISR quorum")
	}
	ha(t, "up", "-d", "--wait", "--wait-timeout", "120", "broker1", "broker2")
	stopped = false
	ha(t, "up", "-d", "--force-recreate", "--wait", "--wait-timeout", "120", "broker1")
	reader, err := kgo.NewClient(kgo.SeedBrokers("localhost:19093", "localhost:19094", "localhost:19095"), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	found := map[string]bool{}
	for len(found) < 2 && ctx.Err() == nil {
		f := reader.PollRecords(ctx, 16)
		for _, r := range f.Records() {
			for _, want := range values {
				if string(r.Value) == string(want) {
					found[event.Hash(want)] = true
				}
			}
		}
	}
	if len(found) != 2 {
		t.Fatal("broker recreation lost acknowledged identities", len(found))
	}
}
