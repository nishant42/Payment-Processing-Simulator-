package fraud

import (
	"context"
	"encoding/json"
	"log"

	"github.com/nishantkumar/payment_simulator/internal/kafka"
	"github.com/nishantkumar/payment_simulator/internal/models"
)

type Detector struct {
	consumer        *kafka.Consumer
	clearedProducer *kafka.Producer
	fraudProducer   *kafka.Producer
}

func NewDetector(brokers []string, inTopic, clearedTopic, fraudTopic string) *Detector {
	return &Detector{
		consumer:        kafka.NewConsumer(brokers, inTopic, "fraud-detector-group"),
		clearedProducer: kafka.NewProducer(brokers, clearedTopic),
		fraudProducer:   kafka.NewProducer(brokers, fraudTopic),
	}
}

func (d *Detector) Start(ctx context.Context) {
	log.Println("Starting Fraud Detection Service...")

	handler := func(ctx context.Context, msg []byte) error {
		var tx models.Transaction
		if err := json.Unmarshal(msg, &tx); err != nil {
			return err
		}

		// Simple rule: amount > 1000 is considered flaggable fraud
		if tx.Amount > 1000 {
			tx.Status = models.StatusFraud
			alert := models.FraudAlert{
				TransactionID: tx.ID,
				Reason:        "High amount",
				Score:         0.95,
				Timestamp:     tx.Timestamp,
			}

			// Produce alert
			d.fraudProducer.Produce(ctx, []byte(tx.ID.String()), alert)
		} else {
			tx.Status = models.StatusApproved // Approved by fraud check
		}

		// Produce the updated transaction to cleared topic
		return d.clearedProducer.Produce(ctx, []byte(tx.ID.String()), tx)
	}

	// This is a blocking call, typically run in a goroutine
	d.consumer.Consume(ctx, handler)
	log.Println("Fraud Detection Service stopped")
}

func (d *Detector) Stop() error {
	d.clearedProducer.Close()
	d.fraudProducer.Close()
	return d.consumer.Close()
}
