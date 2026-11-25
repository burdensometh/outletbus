package main

import (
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
	server := api.Server{Service: svc}
	log.Printf("OutletBus listening on http://%s", addr)
	log.Fatal(http.ListenAndServe(addr, server.Handler()))
}
