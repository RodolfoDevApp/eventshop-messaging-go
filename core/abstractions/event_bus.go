package abstractions

import (
	"context"

	"github.com/rodolfodevapp/eventshop-messaging-go/core/primitives"
)

// EventBus is the messaging port:
// - Integration events via RabbitMQ.
// - In-process commands via CommandDispatcher.
type EventBus interface {
	// Publish publishes an integration event to the broker.
	Publish(ctx context.Context, event primitives.Event) error

	// Subscribe registers a handler for a given event name (routing key or type).
	// Returning EventBus allows fluent chaining.
	Subscribe(eventName string, handler EventHandler) EventBus

	// SendCommand sends an in-process command, typically via CommandDispatcher.
	SendCommand(ctx context.Context, cmd primitives.Command) error
}
