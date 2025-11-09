package primitives

import (
	"time"

	"github.com/google/uuid"
)

// Message is the common base type for Commands and Events.
type Message struct {
	ID            uuid.UUID `json:"id"`
	CorrelationID string    `json:"correlationId"`
	CausationID   string    `json:"causationId"`
	OccurredOnUtc time.Time `json:"occurredOnUtc"`
}

// NewMessage creates a new Message with a new ID and current UTC time.
func NewMessage() Message {
	return Message{
		ID:            uuid.New(),
		CorrelationID: "",
		CausationID:   "",
		OccurredOnUtc: time.Now().UTC(),
	}
}

// NewMessageWith creates a Message with explicit values.
func NewMessageWith(
	id uuid.UUID,
	correlationID string,
	causationID string,
	occurredOnUtc time.Time,
) Message {
	return Message{
		ID:            id,
		CorrelationID: correlationID,
		CausationID:   causationID,
		OccurredOnUtc: occurredOnUtc,
	}
}
