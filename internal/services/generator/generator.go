package generator

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nishantkumar/payment_simulator/internal/kafka"
	"github.com/nishantkumar/payment_simulator/internal/models"
)

type Generator struct {
	producer *kafka.Producer
	tps      int
}

func NewGenerator(brokers []string, topic string, tps int) *Generator {
	return &Generator{
		producer: kafka.NewProducer(brokers, topic),
		tps:      tps,
	}
}

func (g *Generator) Start(ctx context.Context) {
	log.Printf("Starting Transaction Generator at %d TPS...", g.tps)

	// Create a buffered channel for generated transactions
	txChan := make(chan models.Transaction, g.tps)

	var wg sync.WaitGroup

	// Worker pool to publish to Kafka concurrently
	numWorkers := 10
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for tx := range txChan {
				err := g.producer.Produce(ctx, []byte(tx.AccountID), tx)
				if err != nil && ctx.Err() == nil {
					log.Printf("Failed to produce transaction: %v", err)
				}
			}
		}()
	}

	ticker := time.NewTicker(time.Second / time.Duration(g.tps))
	defer ticker.Stop()

	// Generation loop
genLoop:
	for {
		select {
		case <-ctx.Done():
			break genLoop
		case <-ticker.C:
			tx := generateRandomTransaction()
			select {
			case txChan <- tx:
			default:
				log.Println("Warning: generator channel full, dropping transaction")
			}
		}
	}

	close(txChan)
	wg.Wait()
	log.Println("Transaction Generator stopped")
}

func (g *Generator) Stop() error {
	return g.producer.Close()
}

func generateRandomTransaction() models.Transaction {
	amount := rand.Float64() * 1000

	// 5% chance of simulating fraud (e.g. amount > 900)
	if rand.Float32() < 0.05 {
		amount = 900 + rand.Float64()*5000
	}

	return models.Transaction{
		ID:        uuid.New(),
		AccountID: fmt.Sprintf("ACC-%d", rand.Intn(10000)),
		Merchant:  fmt.Sprintf("MERCH-%d", rand.Intn(100)),
		Amount:    amount,
		Currency:  "USD",
		Status:    models.StatusPending,
		Timestamp: time.Now(),
	}
}
