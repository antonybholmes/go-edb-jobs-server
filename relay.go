package main

import (
	"context"
	"log"
	"time"

	dbjobs "github.com/antonybholmes/go-jobs/db"
)

type Relay struct {
	db *dbjobs.PostgresRunStore
}

func NewRelay(db *dbjobs.PostgresRunStore) *Relay {
	return &Relay{db: db}
}

// Start runs the background relay loop until ctx is canceled.
func (r *Relay) Start(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("Stopping outbox relay...")
			return
		case <-ticker.C:
			r.Flush(ctx)
		}
	}
}

// Flush fetches up to 20 pending outbox rows and sends them one by one.
func (r *Relay) Flush(ctx context.Context) {
	r.db.RunJobs(ctx)
}
