package bus

import (
	"context"
	"errors"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Publisher struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	queue   string
	returns chan amqp.Return
}

func OpenPublisher(ctx context.Context, address, queue string) (*Publisher, error) {
	p := &Publisher{queue: queue, returns: make(chan amqp.Return, 1)}
	conn, err := open(ctx, address, queue, func(ch *amqp.Channel) error {
		p.channel = ch
		ch.NotifyReturn(p.returns)
		return ch.Confirm(false)
	})
	if err != nil {
		return nil, err
	}
	p.conn = conn
	return p, nil
}

func (p *Publisher) Publish(ctx context.Context, msg Message) error {
	confirmation, err := p.channel.PublishWithDeferredConfirmWithContext(ctx, "", p.queue, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: msg.ID, Body: msg.Body,
	})
	if err != nil {
		return err
	}
	ack, err := confirmation.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ack {
		return errors.New("broker did not confirm publication")
	}
	// RabbitMQ sends basic.return before the confirm for a mandatory unroutable message.
	select {
	case returned, ok := <-p.returns:
		if ok {
			return fmt.Errorf("unroutable event %s: %s", returned.MessageId, returned.ReplyText)
		}
	default:
	}
	return nil
}

func (p *Publisher) Close() { closeConnection(p.conn) }
