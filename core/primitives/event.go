package primitives

// Event represents "something already happened in my domain".
type Event interface {
	GetMessage() *Message
	GetRoutingKey() string
	SetRoutingKey(string)
}

// BaseEvent is a reusable base that embeds Message and adds RoutingKey.
type BaseEvent struct {
	Message
	RoutingKey string `json:"routingKey"`
}

// NewBaseEvent creates a BaseEvent with a new Message.
func NewBaseEvent() BaseEvent {
	return BaseEvent{
		Message:    NewMessage(),
		RoutingKey: "",
	}
}

// NewBaseEventWith creates a BaseEvent with an existing Message and routing key.
func NewBaseEventWith(msg Message, routingKey string) BaseEvent {
	return BaseEvent{
		Message:    msg,
		RoutingKey: routingKey,
	}
}

// GetMessage implements Event.
func (e *BaseEvent) GetMessage() *Message {
	return &e.Message
}

// GetRoutingKey implements Event.
func (e *BaseEvent) GetRoutingKey() string {
	return e.RoutingKey
}

// SetRoutingKey implements Event.
func (e *BaseEvent) SetRoutingKey(rk string) {
	e.RoutingKey = rk
}
