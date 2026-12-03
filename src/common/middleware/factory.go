package middleware

import (
	"fmt"
	"log/slog"
	"os"

	amqp "github.com/rabbitmq/amqp091-go"
)

var OnConnectionLost = func(err error) {
	slog.Error("AMQP connection lost, exiting so the node gets restarted", "err", err)
	os.Exit(1)
}

func watchClose(connClosed, chanClosed <-chan *amqp.Error) {
	var err *amqp.Error
	select {
	case err = <-connClosed:
	case err = <-chanClosed:
	}
	if err != nil {
		OnConnectionLost(err)
	}
}

func connect(settings ConnSettings) (*amqp.Connection, *amqp.Channel, error) {
	url := fmt.Sprintf("amqp://guest:guest@%s:%d/", settings.Hostname, settings.Port)
	connection, err := amqp.Dial(url)
	if err != nil {
		return nil, nil, ErrMessageMiddlewareDisconnected
	}

	channel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, nil, ErrMessageMiddlewareDisconnected
	}

	if err := channel.Confirm(false); err != nil {
		_ = connection.Close()
		return nil, nil, ErrMessageMiddlewareDisconnected
	}

	go watchClose(connection.NotifyClose(make(chan *amqp.Error, 1)), channel.NotifyClose(make(chan *amqp.Error, 1)))
	return connection, channel, nil
}

func CreateQueueMiddleware(queueName string, connectionSettings ConnSettings) (Middleware, error) {
	connection, channel, err := connect(connectionSettings)
	if err != nil {
		return nil, err
	}

	_, err = channel.QueueDeclare(
		queueName,
		false, // durable
		false, // autoDelete
		false, // exclusive
		false, // noWait
		nil,
	)
	if err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, ErrMessageMiddlewareDisconnected
	}

	return &queueMiddleware{
		commonMiddleware: commonMiddleware{connection: connection, channel: channel, prefetch: connectionSettings.Prefetch, duplicateProb: connectionSettings.DuplicateProb},
		queueName:        queueName,
	}, nil
}

func CreateExchangeMiddleware(exchange string, keys []string, connectionSettings ConnSettings) (ExchangeMiddleware, error) {
	connection, channel, err := connect(connectionSettings)
	if err != nil {
		return nil, err
	}

	err = channel.ExchangeDeclare(
		exchange,
		"direct",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, ErrMessageMiddlewareDisconnected
	}

	return &exchangeMiddleware{
		commonMiddleware: commonMiddleware{connection: connection, channel: channel, prefetch: connectionSettings.Prefetch, duplicateProb: connectionSettings.DuplicateProb},
		exchange:         exchange,
		keys:             keys,
	}, nil
}
