package primitives

// Command represents an intent "do X".
type Command interface {
	GetMessage() *Message
}

// BaseCommand is a reusable base that embeds Message.
// Domain commands can embed this type.
type BaseCommand struct {
	Message
}

// NewBaseCommand creates a BaseCommand with a new Message.
func NewBaseCommand() BaseCommand {
	return BaseCommand{
		Message: NewMessage(),
	}
}

// NewBaseCommandWith creates a BaseCommand with an existing Message.
func NewBaseCommandWith(msg Message) BaseCommand {
	return BaseCommand{
		Message: msg,
	}
}

// GetMessage implements Command.
func (c *BaseCommand) GetMessage() *Message {
	return &c.Message
}
