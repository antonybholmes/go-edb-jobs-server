package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"time"

	awsjobs "github.com/antonybholmes/go-jobs/aws"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type OutboxRow struct {
	ID        string
	Payload   string
	CreatedAt time.Time
}

type Relay struct {
	db       *sql.DB
	jobQueue *awsjobs.SQSJobQueue
	queueURL string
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
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		log.Printf("ERROR outbox begin tx: %v", err)
		return
	}
	defer tx.Rollback()

	// Lock up to 20 rows so multiple API instances don't double-send
	rows, err := tx.QueryContext(ctx, `
		SELECT id, payload, created_at
		FROM outbox
		ORDER BY created_at ASC
		LIMIT 20
		FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		log.Printf("ERROR outbox query: %v", err)
		return
	}
	defer rows.Close()

	var pending []OutboxRow
	for rows.Next() {
		var row OutboxRow
		if err := rows.Scan(&row.ID, &row.Payload, &row.CreatedAt); err != nil {
			log.Printf("ERROR outbox scan: %v", err)
			return
		}
		pending = append(pending, row)
	}
	if err := rows.Err(); err != nil {
		log.Printf("ERROR outbox rows: %v", err)
		return
	}

	if len(pending) == 0 {
		return
	}

	// Send each message individually
	for _, msg := range pending {
		sendCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, err := r.jobQueue.SendMessage(sendCtx, &sqs.SendMessageInput{
			QueueUrl:    &r.queueURL,
			MessageBody: aws.String(msg.Payload),
		})
		cancel()

		if err != nil {
			// Check if this specific payload is permanently invalid (poison pill)
			var invalidMsg *types.InvalidMessageContents
			if errors.As(err, &invalidMsg) {
				log.Printf("CRITICAL: invalid payload in outbox row %s, removing: %v", msg.ID, err)
				_, _ = tx.ExecContext(ctx, `DELETE FROM outbox WHERE id = $1`, msg.ID)
				continue
			}

			// Transient error (SQS down, timeout, throttling):
			// Stop processing the rest of the loop and leave remaining rows in the DB for the next tick.
			log.Printf("WARN: failed to send outbox row %s (will retry next tick): %v", msg.ID, err)
			break
		}

		// Delete row immediately upon successful send
		if _, err := tx.ExecContext(ctx, `DELETE FROM outbox WHERE id = $1`, msg.ID); err != nil {
			log.Printf("ERROR deleting sent outbox row %s: %v", msg.ID, err)
			break
		}
	}

	if err := tx.Commit(); err != nil {
		log.Printf("ERROR committing outbox flush: %v", err)
	}
}
