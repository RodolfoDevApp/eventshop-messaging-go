package abstractions

import (
	"context"

	"github.com/rodolfodevapp/eventshop-messaging-go/core/primitives"
)

// EventHandler handles integration events.
type EventHandler interface {
	Handle(ctx context.Context, event primitives.Event) error
}
