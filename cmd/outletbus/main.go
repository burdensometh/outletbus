package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"path/filepath"

	"outletbus/api"
	"outletbus/channel"
	"outletbus/clock"
	"outletbus/fault"
	"outletbus/model"
	"outletbus/service"
	"outletbus/storage"
)

func main() {
	var addr, data string
	flag.StringVar(&addr, "listen", "127.0.0.1:8087", "listen address")
	flag.StringVar(&data, "data", "var", "data directory")
	flag.Parse()
	store, err := storage.Open(filepath.Join(data, "outletbus.json"), fault.New())
	if err != nil {
		log.Fatal(err)
	}
	channels := channel.NewRegistry()
	sink := channel.NewFileSink(filepath.Join(data, "outbox"))
	channels.Register(model.ChannelEmail, sink)
	channels.Register(model.ChannelInbox, sink)
	channels.Register(model.ChannelWebhook, channel.Webhook{})
	svc := service.New(store, channels, clock.Real{})

	// Open v2 (or older) stock is upgraded to the v3 target index online:
	// watermark batches commit while the HTTP server already serves traffic,
	// and new deliveries/retractions are indexed by the commit path. A
	// restart resumes from the durable watermark.
	go func() {
		report, err := svc.BackfillIndex(context.Background(), 512)
		if err != nil {
			log.Printf("v3 target-index backfill interrupted: %v; resume on next start or POST /v1/backfill", err)
			return
		}
		log.Printf("v3 target index ready: %d receipts indexed across %d batches (completed=%v)", report.Receipts, report.Batches, report.Completed)
	}()

	server := api.Server{Service: svc}
	log.Printf("OutletBus listening on http://%s", addr)
	log.Fatal(http.ListenAndServe(addr, server.Handler()))
}
