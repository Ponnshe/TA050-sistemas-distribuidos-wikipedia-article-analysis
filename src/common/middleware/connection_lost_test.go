package middleware

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func captureConnectionLost(t *testing.T) <-chan error {
	t.Helper()
	lost := make(chan error, 1)
	previous := OnConnectionLost
	OnConnectionLost = func(err error) { lost <- err }
	t.Cleanup(func() { OnConnectionLost = previous })
	return lost
}

func TestWatchCloseIgnoresRequestedClose(t *testing.T) {
	lost := captureConnectionLost(t)
	connClosed, chanClosed := make(chan *amqp.Error), make(chan *amqp.Error)
	close(chanClosed)
	watchClose(connClosed, chanClosed)
	select {
	case err := <-lost:
		t.Fatalf("un cierre pedido por el nodo no debe terminarlo: %v", err)
	default:
	}
}

func TestWatchCloseReportsLostConnection(t *testing.T) {
	lost := captureConnectionLost(t)
	connClosed, chanClosed := make(chan *amqp.Error, 1), make(chan *amqp.Error)
	connClosed <- &amqp.Error{Code: amqp.ConnectionForced, Reason: "broker forced"}
	watchClose(connClosed, chanClosed)
	select {
	case <-lost:
	case <-time.After(time.Second):
		t.Fatal("una conexion cerrada por el broker debe terminar el nodo")
	}
}

func TestWatchCloseReportsLostChannel(t *testing.T) {
	lost := captureConnectionLost(t)
	connClosed, chanClosed := make(chan *amqp.Error), make(chan *amqp.Error, 1)
	chanClosed <- &amqp.Error{Code: amqp.PreconditionFailed, Reason: "channel exception"}
	watchClose(connClosed, chanClosed)
	select {
	case <-lost:
	case <-time.After(time.Second):
		t.Fatal("un canal cerrado por el broker debe terminar el nodo")
	}
}
