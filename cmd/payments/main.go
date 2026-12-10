package main

import (
	"context"
	"net/http"

	"vyshmarket/internal/bootstrap"
	"vyshmarket/internal/bus"
	"vyshmarket/internal/outbox"
	"vyshmarket/internal/payments"
	"vyshmarket/internal/wire"
	"vyshmarket/internal/worker"
)

func main() {
	bootstrap.Run(func(ctx context.Context) (http.Handler, error) {
		db, err := bootstrap.Database(ctx, payments.Schema)
		if err != nil {
			return nil, err
		}
		service := payments.New(db)
		address := bootstrap.Env("AMQP_URL", "amqp://guest:guest@localhost:5672/")
		go outbox.Run(ctx, db, address, wire.Results)
		go bus.Consume(ctx, address, wire.Requests, service.AcceptRequest)
		for range 4 {
			go worker.Poll(ctx, "payment inbox", service.ProcessInbox)
		}
		return service.Handler(), nil
	})
}
