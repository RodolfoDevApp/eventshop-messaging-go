package rabbitmq

// RabbitMqOptions contiene la configuracion basica para el bus.
type RabbitMqOptions struct {
	URI          string
	ExchangeName string
	QueuePrefix  string
	Prefetch     int
	RetryDelayMs int
}

// NewRabbitMqOptions crea una nueva instancia de opciones.
func NewRabbitMqOptions(uri, exchangeName, queuePrefix string, prefetch, retryDelayMs int) RabbitMqOptions {
	return RabbitMqOptions{
		URI:          uri,
		ExchangeName: exchangeName,
		QueuePrefix:  queuePrefix,
		Prefetch:     prefetch,
		RetryDelayMs: retryDelayMs,
	}
}

// TopicDefaults usa valores por defecto similares a los de Java.
func TopicDefaults(uri, exchangeName, queuePrefix string) RabbitMqOptions {
	return RabbitMqOptions{
		URI:          uri,
		ExchangeName: exchangeName,
		QueuePrefix:  queuePrefix,
		Prefetch:     32,
		RetryDelayMs: 30_000,
	}
}
