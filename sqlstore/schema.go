package sqlstore

import (
	"context"
	"fmt"
)

// Schema returns additive, idempotent DDL. Model tables remain application-owned.
// DDL is not atomic on MySQL; run migrations before enabling the runtime.
func Schema(config Config) ([]string, error) {
	c, err := NormalizeConfig(config)
	if err != nil {
		return nil, err
	}
	suffix := ""
	outboxIndex := ""
	if c.Dialect == MySQL {
		suffix = " ENGINE=InnoDB"
		outboxIndex = ",\n INDEX pending_events (published_at, occurred_at, event_id)"
	}
	statements := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
 transition_id VARCHAR(128) NOT NULL PRIMARY KEY,
 scope_id CHAR(64) NOT NULL,
 new_version BIGINT NOT NULL,
 occurred_at BIGINT NOT NULL,
 entry_json TEXT NOT NULL,
 UNIQUE (scope_id, new_version)
)%s`, c.quote(c.HistoryTable), suffix),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
 scope_id CHAR(64) NOT NULL,
 key_hash CHAR(64) NOT NULL,
 created_at BIGINT NOT NULL,
 receipt_json TEXT NOT NULL,
 PRIMARY KEY (scope_id, key_hash)
)%s`, c.quote(c.ReceiptsTable), suffix),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
 event_id VARCHAR(191) NOT NULL PRIMARY KEY,
 scope_id CHAR(64) NOT NULL,
 new_version BIGINT NOT NULL,
 occurred_at BIGINT NOT NULL,
 event_json TEXT NOT NULL,
 published_at BIGINT NULL%s
)%s`, c.quote(c.OutboxTable), outboxIndex, suffix),
	}
	if c.Dialect != MySQL {
		indexName := "model_states_outbox_pending_" + keyHash(c.OutboxTable)[:16]
		statements = append(statements, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (published_at, occurred_at, event_id)", c.quote(indexName), c.quote(c.OutboxTable)))
	}
	return statements, nil
}

func Migrate(ctx context.Context, db DBTX, c Config) error {
	if db == nil {
		return fmt.Errorf("sqlstore: missing migration connection")
	}
	statements, err := Schema(c)
	if err != nil {
		return err
	}
	for _, q := range statements {
		if _, err := db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("sqlstore: migrate: %w", err)
		}
	}
	return nil
}
func (s *Store) Migrate(ctx context.Context) error { return Migrate(ctx, s.db, s.config) }
