package queue

import (
	"context"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

// KafkaProducer publishes task messages to priority-based Kafka topics.
type KafkaProducer struct {
	writers map[string]*kafka.Writer
}

// NewKafkaProducer creates Kafka writers for the three priority topics
// (high, normal, low) using the provided broker addresses.
func NewKafkaProducer(brokers []string) *KafkaProducer {
	topics := []string{TopicHigh, TopicNormal, TopicLow, TopicCancel}
	writers := make(map[string]*kafka.Writer, len(topics))

	for _, topic := range topics {
		writers[topic] = &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireOne,
			Async:        false,
		}
	}

	return &KafkaProducer{writers: writers}
}

// Publish sends payload to the Kafka topic determined by the priority option.
// Use WithKey and WithPriority to control routing.
func (p *KafkaProducer) Publish(ctx context.Context, payload []byte, opts ...PublishOption) error {
	o := NewPublishOptions(opts...)
	topic := ResolveTopic(o)

	writer, ok := p.writers[topic]
	if !ok {
		return fmt.Errorf("no writer for topic %s", topic)
	}

	msg := kafka.Message{
		Value: payload,
	}
	if o.Key != "" {
		msg.Key = []byte(o.Key)
	}

	if err := writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka publish to %s: %w", topic, err)
	}
	return nil
}

// Close shuts down all Kafka writers.
func (p *KafkaProducer) Close() error {
	var firstErr error
	for topic, w := range p.writers {
		if err := w.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("close kafka writer %s: %w", topic, err)
		}
	}
	return firstErr
}

// ---------------------------------------------------------------------------
// KafkaConsumer
// ---------------------------------------------------------------------------

// KafkaConsumer reads messages from Kafka topics using a consumer group.
type KafkaConsumer struct {
	brokers []string
	groupID string
}

// NewKafkaConsumer creates a Kafka consumer that will join the given consumer
// group when Subscribe is called.
func NewKafkaConsumer(brokers []string, groupID string) *KafkaConsumer {
	return &KafkaConsumer{
		brokers: brokers,
		groupID: groupID,
	}
}

// Subscribe starts consuming from the specified topics and invokes handler for
// each message. It blocks until ctx is cancelled.
func (c *KafkaConsumer) Subscribe(ctx context.Context, topics []string, handler MessageHandler) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     c.brokers,
		GroupID:     c.groupID,
		GroupTopics: topics,
		MinBytes:    1,
		MaxBytes:    10e6, // 10 MB
	})
	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil // context cancelled, normal shutdown
			}
			return fmt.Errorf("kafka read: %w", err)
		}

		qMsg := Message{
			Topic:   msg.Topic,
			Key:     string(msg.Key),
			Payload: msg.Value,
		}
		if err := handler(ctx, qMsg); err != nil {
			log.Printf("[KafkaConsumer] handler error on topic %s: %v", msg.Topic, err)
		}
	}
}

// Close is a no-op; the reader is closed when Subscribe returns.
func (c *KafkaConsumer) Close() error {
	return nil
}
