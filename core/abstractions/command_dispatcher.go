package abstractions

import (
	"context"

	"github.com/rodolfodevapp/eventshop-messaging-go/core/primitives"
)

// CommandDispatcher is the in-process command bus abstraction.
type CommandDispatcher interface {
	Dispatch(ctx context.Context, cmd primitives.Command) error
}
