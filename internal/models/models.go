package models

import (
	"time"

	"github.com/google/uuid"
)

type TransactionStatus string

const (
	StatusPending  TransactionStatus = "PENDING"
	StatusApproved TransactionStatus = "APPROVED"
	StatusDeclined TransactionStatus = "DECLINED"
	StatusSettled  TransactionStatus = "SETTLED"
	StatusFraud    TransactionStatus = "FRAUD"
)

type Transaction struct {
	ID        uuid.UUID         `json:"id"`
	AccountID string            `json:"account_id"`
	Merchant  string            `json:"merchant"`
	Amount    float64           `json:"amount"`
	Currency  string            `json:"currency"`
	Status    TransactionStatus `json:"status"`
	Timestamp time.Time         `json:"timestamp"`
}

type FraudAlert struct {
	TransactionID uuid.UUID `json:"transaction_id"`
	Reason        string    `json:"reason"`
	Score         float64   `json:"score"`
	Timestamp     time.Time `json:"timestamp"`
}

type Settlement struct {
	TransactionID uuid.UUID `json:"transaction_id"`
	Amount        float64   `json:"amount"`
	Timestamp     time.Time `json:"timestamp"`
}
