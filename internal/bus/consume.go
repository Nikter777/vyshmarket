package bus

import (
	"context"
	"errors"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"vyshmarket/internal/worker"
)

func Consume(ctx context.Context, address, queue string, persist func(context.Context, Message) error) {
	for ctx.Err() == nil {
		err := consumeSession(ctx, address, queue, persist)
		if ctx.Err() == nil {
			slog.Warn("consumer will reconnect", "queue", queue, "error", err)
			worker.Wait(ctx, time.Second)
		}
	}
}

func consumeSession(ctx context.Context, address, queue string, persist func(context.Context, Message) error) error {
	var ch *amqp.Channel
	var deliveries <-chan amqp.Delivery
	conn, err := open(ctx, address, queue, func(channel *amqp.Channel) error {
		ch = channel
		if err := ch.Qos(1, 0, false); err != nil {
			return err
		}
		var err error
		deliveries, err = ch.Consume(queue, "", false, false, false, false, nil)
		return err
	})
	if err != nil {
		return err
	}
	defer closeConnection(conn)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case delivery, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			for ctx.Err() == nil && !ch.IsClosed() {
				attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := persist(attempt, Message{ID: delivery.MessageId, Body: delivery.Body})
				cancel()
				if err == nil {
					if err := delivery.Ack(false); err != nil {
						return err
					}
					break
				}
				slog.Warn("delivery is still unacknowledged", "queue", queue, "error", err)
				worker.Wait(ctx, time.Second)
			}
		}
	}
}
