package channel_test

import (
	"context"
	"os"
	"outletbus/channel"
	"outletbus/model"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileSinkReplaysIdempotencyWithoutSecondEffect(t *testing.T) {
	root := t.TempDir()
	sink := channel.NewFileSink(root)
	target := model.Target{ID: "t", Kind: model.ChannelEmail, Address: "a"}
	payload := model.Payload{AggregateKey: "k", Version: 1, Digest: "d"}
	if _, err := sink.Deliver(context.Background(), target, payload, "same"); err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Deliver(context.Background(), target, payload, "same"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(root, "t.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), "\n") != 1 {
		t.Fatalf("duplicate effect: %s", data)
	}
}
