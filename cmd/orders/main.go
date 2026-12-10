package main

import (
	"context"
	"net/http"

	"vyshmarket/internal/bootstrap"
	"vyshmarket/internal/bus"
	"vyshmarket/internal/orders"
	"vyshmarket/internal/outbox"
	"vyshmarket/internal/wire"
)

func main() {
	bootstrap.Run(func(ctx context.Context) (http.Handler, error) {
		db, err := bootstrap.Database(ctx, orders.Schema)
		if err != nil {
			return nil, err
		}
		service := orders.New(db)
		address := bootstrap.Env("AMQP_URL", "amqp://guest:guest@localhost:5672/")
		go outbox.Run(ctx, db, address, wire.Requests)
		go bus.Consume(ctx, address, wire.Results, service.AcceptResult)
		return service.Handler(), nil
	})
}
