package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Producer abstracts the kafka.Writer
type Producer struct {
	writer *kafka.Writer
}

func NewProducer(brokers []string, topic string) *Producer {
	w := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.LeastBytes{},
		BatchSize:              100, // Optimize for throughput
		BatchTimeout:           10 * time.Millisecond,
		AllowAutoTopicCreation: true,
	}
	return &Producer{writer: w}
}

// Produce serializes the generic message to JSON and writes it to Kafka
func (p *Producer) Produce(ctx context.Context, key []byte, msg interface{}) error {
	val, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:   key,
		Value: val,
	})
}

// Close gracefully closes the producer
func (p *Producer) Close() error {
	return p.writer.Close()
}

// Consumer abstracts the kafka.Reader
type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers []string, topic string, groupID string) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  groupID,
		Topic:    topic,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})
	return &Consumer{reader: r}
}

// Consume executes a handler function for each message received
func (c *Consumer) Consume(ctx context.Context, handler func(ctx context.Context, msg []byte) error) {
	for {
		m, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				// Context got cancelled, normal shutdown
				log.Printf("Consumer context cancelled for %s", c.reader.Config().Topic)
				return
			}
			log.Printf("Error fetching message: %v", err)
			continue
		}

		err = handler(ctx, m.Value)
		if err != nil {
			log.Printf("Error handling message: %v", err)
			continue
		}

		err = c.reader.CommitMessages(ctx, m)
		if err != nil {
			log.Printf("Error committing message: %v", err)
		}
	}
}

// Close gracefully closes the consumer
func (c *Consumer) Close() error {
	return c.reader.Close()
}
