package queue

import "context"

// Producer is the interface for publishing backtest task messages to a queue backend.
type Producer interface {
	// Publish sends the payload to the appropriate topic/queue.
	// Use PublishOption functions to set the message key and priority.
	Publish(ctx context.Context, payload []byte, opts ...PublishOption) error

	// Close releases any resources held by the producer.
	Close() error
}

// Topic names for priority-based routing.
const (
	TopicHigh   = "backtest.tasks.high"
	TopicNormal = "backtest.tasks.normal"
	TopicLow    = "backtest.tasks.low"
	TopicCancel = "backtest.tasks.cancel"
	TopicResult = "backtest.results"
)

// Message represents a single consumed message from a queue backend.
type Message struct {
	Topic   string
	Key     string
	Payload []byte
}

// MessageHandler is a callback invoked for each consumed message.
type MessageHandler func(ctx context.Context, msg Message) error

// Consumer is the interface for consuming messages from a queue backend.
type Consumer interface {
	// Subscribe starts consuming messages from the given topics.
	// It blocks until ctx is cancelled, calling handler for each message.
	Subscribe(ctx context.Context, topics []string, handler MessageHandler) error

	// Close releases any resources held by the consumer.
	Close() error
}

// publishOptions holds the resolved options for a single Publish call.
type publishOptions struct {
	Key      string
	Priority int
	Topic    string // if set, overrides priority-based topic selection
}

// PublishOption is a functional option for configuring a Publish call.
type PublishOption func(*publishOptions)

// WithKey sets the message key, typically the task ID, used for partitioning
// so that messages for the same task are routed to the same partition.
func WithKey(key string) PublishOption {
	return func(o *publishOptions) {
		o.Key = key
	}
}

// WithPriority sets the priority level which determines the target topic.
// Priority 1 -> high, 2-5 -> normal, 6-10 -> low.
func WithPriority(level int) PublishOption {
	return func(o *publishOptions) {
		o.Priority = level
	}
}

// WithTopic overrides the priority-based topic selection and publishes
// directly to the specified topic. Used for cancel messages, etc.
func WithTopic(topic string) PublishOption {
	return func(o *publishOptions) {
		o.Topic = topic
	}
}

// NewPublishOptions applies all provided PublishOption functions and returns
// the resolved publishOptions struct. Defaults to priority 5 (normal).
func NewPublishOptions(opts ...PublishOption) publishOptions {
	o := publishOptions{
		Priority: 5, // default normal priority
	}
	for _, fn := range opts {
		fn(&o)
	}
	return o
}

// ResolveTopic returns the topic from options: if Topic is explicitly set,
// use it; otherwise derive from Priority.
func ResolveTopic(o publishOptions) string {
	if o.Topic != "" {
		return o.Topic
	}
	return TopicForPriority(o.Priority)
}

// TopicForPriority maps a numeric priority level (1-10) to the corresponding
// Kafka topic name.
//
//	priority <= 1  -> backtest.tasks.high
//	priority <= 5  -> backtest.tasks.normal
//	priority > 5   -> backtest.tasks.low
func TopicForPriority(priority int) string {
	switch {
	case priority <= 1:
		return TopicHigh
	case priority <= 5:
		return TopicNormal
	default:
		return TopicLow
	}
}
