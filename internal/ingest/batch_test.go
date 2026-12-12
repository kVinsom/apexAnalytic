package ingest

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

type batchPublisher struct {
	batches int
	events  int
	err     error
}

func (p *batchPublisher) Publish(context.Context, string, []byte, []byte) error {
	panic("batch adapter unexpectedly fell back to single write")
}
func (p *batchPublisher) PublishBatch(_ context.Context, items []Publication) error {
	p.batches++
	p.events += len(items)
	return p.err
}
func TestBatchAdapterRequiresAllConfirmations(t *testing.T) {
	p := &batchPublisher{err: errors.New("one unconfirmed item")}
	h := handler(&pub{})
	h.pub = p
	body := bytes.Join([][]byte{valid(), valid()}, []byte{'\n'})
	if request(h, body, token, "") != 503 {
		t.Fatal("partial batch acknowledged")
	}
	p.err = nil
	if request(h, body, token, "") != 204 || p.batches != 2 || p.events != 4 {
		t.Fatal("whole-batch replay lost events")
	}
}
