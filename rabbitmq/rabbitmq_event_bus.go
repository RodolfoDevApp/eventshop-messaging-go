package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"reflect"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rodolfodevapp/eventshop-messaging-go/core/abstractions"
	"github.com/rodolfodevapp/eventshop-messaging-go/core/primitives"
)

// RabbitMqEventBus implementa EventBus sobre RabbitMQ.
// Loggea lo que publica y lo que recibe.
type RabbitMqEventBus struct {
	opts        RabbitMqOptions
	dispatcher  abstractions.CommandDispatcher
	logger      *log.Logger
	subsMu      sync.RWMutex
	subscribers map[string][]abstractions.EventHandler

	connMu sync.Mutex
	conn   *amqp.Connection
	ch     *amqp.Channel
}

// NewRabbitMqEventBus crea un nuevo bus.
// dispatcher puede ser nil si solo quieres eventos y no commands.
func NewRabbitMqEventBus(
	opts RabbitMqOptions,
	dispatcher abstractions.CommandDispatcher,
	logger *log.Logger,
) *RabbitMqEventBus {
	if logger == nil {
		logger = log.New(os.Stdout, "[RabbitMqEventBus] ", log.LstdFlags|log.Lmicroseconds)
	}
	return &RabbitMqEventBus{
		opts:        opts,
		dispatcher:  dispatcher,
		logger:      logger,
		subscribers: make(map[string][]abstractions.EventHandler),
	}
}

// Publish publica un evento de integracion.
// El tipo se obtiene del nombre del struct y se usa como routing key.
// Publish publica un evento de integracion.
func (b *RabbitMqEventBus) Publish(ctx context.Context, event primitives.Event) error {
	if event == nil {
		return fmt.Errorf("event is nil")
	}

	if err := b.ensureConnected(); err != nil {
		return err
	}

	var envelope primitives.IntegrationEventEnvelope

	if ev, ok := event.(*primitives.IntegrationEventEnvelope); ok {
		envelope = *ev
	} else {
		eventType := typeNameOf(event)

		payloadBytes, err := json.Marshal(event)
		if err != nil {
			b.logger.Printf("Error marshaling event type=%s: %v", eventType, err)
			return err
		}

		envelope = primitives.NewIntegrationEventEnvelope(eventType, string(payloadBytes))
	}

	// Aseguramos routingKey: si no viene, usamos el Type del envelope
	routingKey := envelope.GetRoutingKey()
	if routingKey == "" {
		routingKey = envelope.Type
		envelope.SetRoutingKey(routingKey)
	}

	body, err := json.Marshal(envelope)
	if err != nil {
		b.logger.Printf("Error marshaling envelope type=%s: %v", envelope.Type, err)
		return err
	}

	b.logger.Printf("Publishing event type=%s exchange=%s routingKey=%s",
		envelope.Type, b.opts.ExchangeName, routingKey)

	pub := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	}

	if err := b.ch.PublishWithContext(
		ctx,
		b.opts.ExchangeName,
		routingKey,
		false,
		false,
		pub,
	); err != nil {
		b.logger.Printf("Error publishing event type=%s: %v", envelope.Type, err)
		return err
	}

	return nil
}

// Subscribe registra un handler para un nombre de evento (routing key).
// Igual que en Java, luego debes llamar a StartConsumers.
func (b *RabbitMqEventBus) Subscribe(eventName string, handler abstractions.EventHandler) abstractions.EventBus {
	if handler == nil {
		return b
	}

	b.subsMu.Lock()
	defer b.subsMu.Unlock()

	b.logger.Printf("Subscribing handler=%T to eventName=%s", handler, eventName)

	b.subscribers[eventName] = append(b.subscribers[eventName], handler)
	return b
}

// SendCommand manda un command in-process via CommandDispatcher.
func (b *RabbitMqEventBus) SendCommand(ctx context.Context, cmd primitives.Command) error {
	if b.dispatcher == nil {
		return fmt.Errorf("no CommandDispatcher configured for RabbitMqEventBus")
	}
	return b.dispatcher.Dispatch(ctx, cmd)
}

// StartConsumers declara exchange, colas y arranca los consumidores.
// Llama a este metodo al arrancar el microservicio.
func (b *RabbitMqEventBus) StartConsumers(ctx context.Context) error {
	if err := b.ensureConnected(); err != nil {
		return err
	}

	b.subsMu.RLock()
	defer b.subsMu.RUnlock()

	if len(b.subscribers) == 0 {
		b.logger.Printf("StartConsumers called but there are no subscribers")
		return nil
	}

	b.logger.Printf("Starting consumers. subscriptions=%v", keys(b.subscribers))

	for eventName, handlers := range b.subscribers {
		if len(handlers) == 0 {
			continue
		}

		queueName := fmt.Sprintf("%s.%s", b.opts.QueuePrefix, eventName)

		_, err := b.ch.QueueDeclare(
			queueName,
			true,  // durable
			false, // autoDelete
			false, // exclusive
			false, // noWait
			nil,
		)
		if err != nil {
			b.logger.Printf("Error declaring queue=%s: %v", queueName, err)
			return err
		}

		if err := b.ch.QueueBind(
			queueName,
			eventName,
			b.opts.ExchangeName,
			false,
			nil,
		); err != nil {
			b.logger.Printf("Error binding queue=%s to exchange=%s routingKey=%s: %v",
				queueName, b.opts.ExchangeName, eventName, err)
			return err
		}

		b.logger.Printf("Consuming queue='%s' bound to exchange='%s' routingKey='%s'",
			queueName, b.opts.ExchangeName, eventName)

		deliveries, err := b.ch.Consume(
			queueName,
			"",    // consumer tag
			false, // autoAck
			false, // exclusive
			false, // noLocal
			false, // noWait
			nil,
		)
		if err != nil {
			b.logger.Printf("Error starting consumer on queue=%s: %v", queueName, err)
			return err
		}

		// Un consumer por queue.
		go b.consumeLoop(ctx, eventName, deliveries)
	}

	return nil
}

// Stop cierra canal y conexion.
func (b *RabbitMqEventBus) Stop() error {
	b.connMu.Lock()
	defer b.connMu.Unlock()

	b.logger.Printf("Stopping RabbitMqEventBus")

	var firstErr error

	if b.ch != nil {
		if err := b.ch.Close(); err != nil {
			b.logger.Printf("Error closing channel: %v", err)
			if firstErr == nil {
				firstErr = err
			}
		}
		b.ch = nil
	}

	if b.conn != nil {
		if err := b.conn.Close(); err != nil {
			b.logger.Printf("Error closing connection: %v", err)
			if firstErr == nil {
				firstErr = err
			}
		}
		b.conn = nil
	}

	return firstErr
}

// ensureConnected abre la conexion y el canal si no existen.
func (b *RabbitMqEventBus) ensureConnected() error {
	b.connMu.Lock()
	defer b.connMu.Unlock()

	if b.conn != nil && !b.conn.IsClosed() && b.ch != nil && !b.ch.IsClosed() {
		return nil
	}

	// Cerrar recursos previos si estan sucios.
	if b.ch != nil {
		_ = b.ch.Close()
		b.ch = nil
	}
	if b.conn != nil {
		_ = b.conn.Close()
		b.conn = nil
	}

	conn, err := amqp.Dial(b.opts.URI)
	if err != nil {
		b.logger.Printf("Error dialing RabbitMQ uri=%s: %v", b.opts.URI, err)
		return err
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		b.logger.Printf("Error creating channel: %v", err)
		return err
	}

	if err := ch.ExchangeDeclare(
		b.opts.ExchangeName,
		"topic",
		true,  // durable
		false, // autoDelete
		false, // internal
		false, // noWait
		nil,
	); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		b.logger.Printf("Error declaring exchange=%s: %v", b.opts.ExchangeName, err)
		return err
	}

	if b.opts.Prefetch > 0 {
		if err := ch.Qos(b.opts.Prefetch, 0, false); err != nil {
			_ = ch.Close()
			_ = conn.Close()
			b.logger.Printf("Error setting QoS prefetch=%d: %v", b.opts.Prefetch, err)
			return err
		}
	}

	b.conn = conn
	b.ch = ch

	b.logger.Printf("Connected to RabbitMQ. exchange=%s uri=%s", b.opts.ExchangeName, b.opts.URI)
	return nil
}

// consumeLoop procesa los mensajes para una queue/evento.
func (b *RabbitMqEventBus) consumeLoop(
	ctx context.Context,
	eventName string,
	deliveries <-chan amqp.Delivery,
) {
	for {
		select {
		case <-ctx.Done():
			b.logger.Printf("Stopping consumer for eventName=%s due to context cancel", eventName)
			return
		case d, ok := <-deliveries:
			if !ok {
				b.logger.Printf("Delivery channel closed for eventName=%s", eventName)
				return
			}
			b.handleDelivery(eventName, d)
		}
	}
}

// handleDelivery decodifica el envelope y manda al handler.
// Si el handler termina ok se hace Ack; si no, Nack sin requeue.
func (b *RabbitMqEventBus) handleDelivery(eventName string, d amqp.Delivery) {
	var envelope primitives.IntegrationEventEnvelope

	if err := json.Unmarshal(d.Body, &envelope); err != nil {
		b.logger.Printf("Error unmarshaling envelope body. Nack (no requeue). error=%v", err)
		_ = d.Nack(false, false)
		return
	}

	b.logger.Printf("Message received. envelope.type=%s routingKey=%s",
		envelope.Type, envelope.GetRoutingKey())

	b.subsMu.RLock()
	handlers := append([]abstractions.EventHandler(nil), b.subscribers[eventName]...)
	b.subsMu.RUnlock()

	if len(handlers) == 0 {
		b.logger.Printf("No handlers registered for eventName=%s. Ack anyway.", eventName)
		_ = d.Ack(false)
		return
	}

	var handlerErr error

	// Ejecutamos todos los handlers; si alguno falla, Nack sin requeue.
	for _, h := range handlers {
		if h == nil {
			continue
		}

		// Aqui el handler recibe el envelope como primitives.Event.
		// Si necesitas tu propio tipo, puedes hacer:
		//  - type MyEvent struct { ... }
		//  - json.Unmarshal([]byte(envelope.PayloadJSON), &myEvent)
		if err := h.Handle(context.Background(), &envelope); err != nil {
			b.logger.Printf("Handler error for eventName=%s handler=%T error=%v",
				eventName, h, err)
			handlerErr = err
			break
		}
	}

	if handlerErr == nil {
		b.logger.Printf("Handlers completed OK for eventName=%s. Ack message.", eventName)
		if err := d.Ack(false); err != nil {
			b.logger.Printf("Error on Ack: %v", err)
		}
	} else {
		b.logger.Printf("Error handling delivery. Nack message (no requeue).")
		if err := d.Nack(false, false); err != nil {
			b.logger.Printf("Error on Nack: %v", err)
		}
	}
}

// typeNameOf obtiene el nombre simple del tipo del evento.
func typeNameOf(event primitives.Event) string {
	if event == nil {
		return ""
	}
	t := reflect.TypeOf(event)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.Name()
}

// keys devuelve las llaves de un map[string]...
func keys[T any](m map[string][]T) []string {
	result := make([]string, 0, len(m))
	for k := range m {
		result = append(result, k)
	}
	return result
}
