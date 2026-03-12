package processor

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/nishantkumar/payment_simulator/internal/kafka"
	"github.com/nishantkumar/payment_simulator/internal/models"
)

type Processor struct {
	consumer *kafka.Consumer
	producer *kafka.Producer
}

func NewProcessor(brokers []string, inTopic, outTopic string) *Processor {
	return &Processor{
		consumer: kafka.NewConsumer(brokers, inTopic, "payment-processor-group"),
		producer: kafka.NewProducer(brokers, outTopic),
	}
}

func (p *Processor) Start(ctx context.Context) {
	log.Println("Starting Payment Processor Service...")

	handler := func(ctx context.Context, msg []byte) error {
		var tx models.Transaction
		if err := json.Unmarshal(msg, &tx); err != nil {
			return err
		}

		// Since we want sub-50ms latency but this simulates a bank,
		// we'll add a tiny artificial delay (e.g., 5-10ms) to simulate
		// network hop without breaking our 50ms total budget.
		time.Sleep(5 * time.Millisecond)

		tx.Status = models.StatusSettled

		settle := models.Settlement{
			TransactionID: tx.ID,
			Amount:        tx.Amount,
			Timestamp:     time.Now(),
		}

		return p.producer.Produce(ctx, []byte(tx.ID.String()), settle)
	}

	p.consumer.Consume(ctx, handler)
	log.Println("Payment Processor Service stopped")
}

func (p *Processor) Stop() error {
	p.producer.Close()
	return p.consumer.Close()
}
