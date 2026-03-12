package main

import (
	"context"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nishantkumar/payment_simulator/internal/services/fraud"
	"github.com/nishantkumar/payment_simulator/internal/services/generator"
	"github.com/nishantkumar/payment_simulator/internal/services/processor"
	"github.com/nishantkumar/payment_simulator/internal/services/settlement"
	"github.com/nishantkumar/payment_simulator/internal/utils"
)

func main() {
	log.Println("Initializing Payment Simulator...")

	// Kafka configuration
	brokers := []string{"localhost:29092"}
	topicTransactions := "transactions"
	topicCleared := "cleared_transactions"
	topicFraud := "fraud_alerts"
	topicSettlements := "settlements"

	// Setup Graceful Shutdown
	ctx, cancel := utils.SetupGracefulShutdown()
	defer cancel()

	// Initialize Database Pool
	dbUrl := "postgres://user:password@localhost:5433/payment_simulator"
	dbpool, err := pgxpool.New(ctx, dbUrl)
	if err != nil {
		log.Fatalf("Unable to create connection pool: %v\n", err)
	}
	defer dbpool.Close()

	if err := initDB(ctx, dbpool); err != nil {
		log.Fatalf("Failed to initialize database: %v", err)
	}

	// Initialize Services
	tpsTarget := 10000 // Configurable target transactions per second

	genService := generator.NewGenerator(brokers, topicTransactions, tpsTarget)
	fraudService := fraud.NewDetector(brokers, topicTransactions, topicCleared, topicFraud)
	procService := processor.NewProcessor(brokers, topicCleared, topicSettlements)
	settleService := settlement.NewSettler(brokers, topicSettlements, dbpool)

	// Start Services concurrently
	go fraudService.Start(ctx)
	go procService.Start(ctx)
	go settleService.Start(ctx)

	// Wait 5 seconds for consumers to join groups and Kafka to auto-create topics before blasting data
	time.Sleep(5 * time.Second)
	go genService.Start(ctx)

	// Wait for shutdown signal
	utils.WaitForShutdown(ctx, 10*time.Second,
		genService.Stop,
		fraudService.Stop,
		procService.Stop,
		settleService.Stop,
	)

	log.Println("Simulator completely shut down.")
}

func initDB(ctx context.Context, pool *pgxpool.Pool) error {
	query := `
	CREATE TABLE IF NOT EXISTS settlements (
		id SERIAL PRIMARY KEY,
		transaction_id UUID NOT NULL,
		amount DECIMAL(15, 2) NOT NULL,
		timestamp TIMESTAMP NOT NULL
	);`
	_, err := pool.Exec(ctx, query)
	return err
}
