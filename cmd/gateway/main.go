package main

import (
	"context"
	"net/http"

	"vyshmarket/internal/bootstrap"
	"vyshmarket/internal/gateway"
)

func main() {
	bootstrap.Run(func(context.Context) (http.Handler, error) {
		return gateway.New(bootstrap.Env("ORDERS_URL", "http://localhost:8081"),
			bootstrap.Env("PAYMENTS_URL", "http://localhost:8082"))
	})
}
