package settlement

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nishantkumar/payment_simulator/internal/kafka"
	"github.com/nishantkumar/payment_simulator/internal/models"
)

type Settler struct {
	consumer *kafka.Consumer
	dbpool   *pgxpool.Pool
}

func NewSettler(brokers []string, inTopic string, dbpool *pgxpool.Pool) *Settler {
	return &Settler{
		consumer: kafka.NewConsumer(brokers, inTopic, "settlement-group"),
		dbpool:   dbpool,
	}
}

func (s *Settler) Start(ctx context.Context) {
	log.Println("Starting Settlement Service...")

	// Fast batching channel
	batchChan := make(chan models.Settlement, 5000)

	go func() {
		// Flush routine
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		var batch []models.Settlement

		for {
			select {
			case <-ctx.Done():
				return
			case settle := <-batchChan:
				batch = append(batch, settle)
				if len(batch) >= 1000 {
					s.flushBatch(ctx, batch)
					batch = batch[:0]
				}
			case <-ticker.C:
				if len(batch) > 0 {
					s.flushBatch(ctx, batch)
					batch = batch[:0]
				}
			}
		}
	}()

	handler := func(ctx context.Context, msg []byte) error {
		var settle models.Settlement
		if err := json.Unmarshal(msg, &settle); err != nil {
			return err
		}
		batchChan <- settle
		return nil
	}

	s.consumer.Consume(ctx, handler)
	log.Println("Settlement Service stopped")
}

func (s *Settler) flushBatch(ctx context.Context, batch []models.Settlement) {
	if len(batch) == 0 {
		return
	}

	// Create pgx batch
	// Insert query is simplified for PostgreSQL
	tx, err := s.dbpool.Begin(ctx)
	if err != nil {
		log.Printf("Failed to begin db map: %v", err)
		return
	}
	defer tx.Rollback(ctx)

	for _, settle := range batch {
		_, err := tx.Exec(ctx,
			"INSERT INTO settlements (transaction_id, amount, timestamp) VALUES ($1, $2, $3)",
			settle.TransactionID, settle.Amount, settle.Timestamp,
		)
		if err != nil {
			log.Printf("Failed to insert settlement: %v", err)
			return
		}
	}

	err = tx.Commit(ctx)
	if err != nil {
		log.Printf("Failed to commit flush batch: %v", err)
	}
}

func (s *Settler) Stop() error {
	return s.consumer.Close()
}
