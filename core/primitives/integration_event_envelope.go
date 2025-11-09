package primitives

import "time"

// IntegrationEventEnvelope is the generic envelope that travels through RabbitMQ.
type IntegrationEventEnvelope struct {
	BaseEvent
	Type          string    `json:"type"`
	PayloadJSON   string    `json:"payloadJson"`
	OccurredAtUtc time.Time `json:"occurredAtUtc"`
}

// NewIntegrationEventEnvelope creates an envelope for a given type and payload.
// It also sets the routing key to the same type (as in the Java version).
func NewIntegrationEventEnvelope(eventType string, payloadJSON string) IntegrationEventEnvelope {
	base := NewBaseEvent()
	base.SetRoutingKey(eventType)

	return IntegrationEventEnvelope{
		BaseEvent:     base,
		Type:          eventType,
		PayloadJSON:   payloadJSON,
		OccurredAtUtc: time.Now().UTC(),
	}
}

// NewIntegrationEventEnvelopeWith allows using an existing BaseEvent and timestamp.
func NewIntegrationEventEnvelopeWith(
	base BaseEvent,
	eventType string,
	payloadJSON string,
	occurredAtUtc time.Time,
) IntegrationEventEnvelope {
	base.SetRoutingKey(eventType)

	return IntegrationEventEnvelope{
		BaseEvent:     base,
		Type:          eventType,
		PayloadJSON:   payloadJSON,
		OccurredAtUtc: occurredAtUtc,
	}
}
