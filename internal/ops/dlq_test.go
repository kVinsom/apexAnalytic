package ops

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"testing"
	"time"
)

func TestOldestRetainedDistinguishesEmptyFromUnavailable(t *testing.T) {
	for _, name := range []string{"empty", "retained", "fetch timeout", "offset failure"} {
		t.Run(name, func(t *testing.T) {
			failedAt := time.Now().Add(-time.Hour)
			calls := 0
			age, err := oldestRetained(t.Context(), "dlq", func(_ context.Context, end int64) ([]int64, error) {
				if name == "offset failure" {
					return nil, errors.New("topic unavailable")
				}
				offsets := []int64{1, 2, 3, 4, 5, 6}
				if end == -1 && name != "empty" {
					offsets[2]++
				}
				return offsets, nil
			}, func(_ context.Context, part int32, offset int64) (*kgo.Record, error) {
				calls++
				if part != 2 || offset != 3 {
					t.Fatal("unexpected fetch target", part, offset)
				}
				if name == "fetch timeout" {
					return nil, context.DeadlineExceeded
				}
				value, _ := json.Marshal(map[string]time.Time{"failed": failedAt})
				return &kgo.Record{Value: value}, nil
			})
			switch name {
			case "empty":
				if err != nil || calls != 0 || age != 0 {
					t.Fatal(age, calls, err)
				}
			case "retained":
				if err != nil || calls != 1 || age < time.Hour {
					t.Fatal(age, calls, err)
				}
			default:
				if err == nil {
					t.Fatal("unavailable sample reported as healthy")
				}
			}
		})
	}
}

func TestAlertHistoryCannotConfirmPreviousIncident(t *testing.T) {
	incident := time.Now().UTC()
	receipt := AlertReceipt{Alert: "ApexVectorUnavailable", Labels: map[string]string{"instance": "vector:9598"},
		Status: "firing", StartsAt: incident.Add(-time.Hour), Received: incident.Add(time.Second)}
	matches := func() bool {
		raw, _ := json.Marshal(receipt)
		return HasFiringReceipt(string(raw), "ApexVectorUnavailable", "vector:9598", incident)
	}
	if matches() {
		t.Fatal("resend of old incident appeared fresh")
	}
	receipt.StartsAt = incident.Add(time.Millisecond)
	receipt.Status = "resolved"
	if matches() {
		t.Fatal("resolved alert appeared firing")
	}
	receipt.Status = "firing"
	if !matches() {
		t.Fatal("new matching incident was not found")
	}
}
