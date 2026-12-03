package evoke

import (
	"context"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	_ "modernc.org/sqlite"
)

// MigrateFromSQLite copies all events from a SQLite fileStore database into
// this natsStore. Events are published in sequence order with their original
// aggregate ID, event type, and JSON payload preserved. Sequences are
// renumbered by JetStream.
func (dst *natsStore) MigrateFromSQLite(sqliteFile string) (int, error) {
	db, err := sqlx.Open("sqlite", sqliteFile)
	if err != nil {
		return 0, fmt.Errorf("open sqlite: %w", err)
	}
	defer db.Close()

	var rows []struct {
		Sequence    int64  `db:"sequence"`
		RecordedAt  int64  `db:"recorded_at"`
		AggregateID string `db:"aggregate_id"`
		EventType   string `db:"event_type"`
		EventJSON   string `db:"event_json"`
	}

	err = db.Select(&rows, `SELECT * FROM events ORDER BY sequence ASC`)
	if err != nil {
		return 0, fmt.Errorf("select events: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), dst.timeout)
	defer cancel()

	info, err := dst.stream.Info(ctx)
	if err != nil {
		return 0, fmt.Errorf("stream info: %w", err)
	}
	if info.State.Msgs > 0 {
		return 0, fmt.Errorf("stream %q already has %d messages; refusing to migrate into a non-empty stream", info.Config.Name, info.State.Msgs)
	}

	count := 0
	for _, row := range rows {
		aggID, err := uuid.Parse(row.AggregateID)
		if err != nil {
			return count, fmt.Errorf("parse aggregate_id %q (seq %d): %w", row.AggregateID, row.Sequence, err)
		}

		msg := nats.NewMsg(dst.prefix + "." + aggID.String())
		msg.Data = []byte(row.EventJSON)
		msg.Header.Set(headerEventType, row.EventType)
		msg.Header.Set(headerRecordedAt, strconv.FormatInt(row.RecordedAt, 10))

		_, err = dst.js.PublishMsg(ctx, msg, jetstream.WithExpectStream(dst.stream.CachedInfo().Config.Name))
		if err != nil {
			return count, fmt.Errorf("publish seq %d: %w", row.Sequence, err)
		}
		count++
	}

	return count, nil
}
