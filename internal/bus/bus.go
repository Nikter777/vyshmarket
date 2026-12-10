package bus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"vyshmarket/internal/wire"
)

type Message struct {
	ID   string
	Body []byte
}

func Decode[T any](body []byte) (T, error) {
	var event T
	if len(body) > wire.MaxEventBytes {
		return event, errors.New("event too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&event); err != nil {
		return event, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return event, errors.New("expected a single event")
	}
	return event, nil
}

type boundedWriter struct{ net.Conn }

func (c boundedWriter) Write(data []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return 0, err
	}
	return c.Conn.Write(data)
}

func open(ctx context.Context, address, queue string, setup func(*amqp.Channel) error) (*amqp.Connection, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var stop func() bool
	defer func() {
		if stop != nil {
			stop()
		}
	}()
	conn, err := amqp.DialConfig(address, amqp.Config{
		Heartbeat: 5 * time.Second,
		Dial: func(network, endpoint string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, endpoint)
			if err != nil {
				return nil, err
			}
			stop = context.AfterFunc(ctx, func() { conn.Close() })
			return boundedWriter{Conn: conn}, nil
		},
	})
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err == nil {
		_, err = ch.QueueDeclare(queue, true, false, false, false, amqp.Table{
			"x-queue-type": "quorum", "x-delivery-limit": int32(-1),
		})
	}
	if err == nil {
		err = setup(ch)
	}
	if err != nil {
		closeConnection(conn)
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		closeConnection(conn)
		return nil, err
	}
	return conn, nil
}

func closeConnection(conn *amqp.Connection) {
	conn.CloseDeadline(time.Now().Add(time.Second))
}
