// Package sqlstore implements atomic model-state persistence using database/sql.
// It imports no SQL drivers: applications register their selected driver.
package sqlstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
)

type Dialect string

const (
	SQLite   Dialect = "sqlite"
	Postgres Dialect = "postgres"
	MySQL    Dialect = "mysql"
)

type Config struct {
	Dialect       Dialect
	HistoryTable  string
	ReceiptsTable string
	OutboxTable   string
	// SQLiteImmediate asserts that the application configured every SQLite
	// transaction to begin IMMEDIATE (e.g. sqlite3 DSN _txlock=immediate).
	// This skips the scoped no-op UPDATE used to acquire a writer lock. Keep
	// false unless the connection provider guarantees immediate transactions.
	SQLiteImmediate bool
}

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func validIdentifier(s string) bool { return len(s) > 0 && len(s) <= 63 && identifier.MatchString(s) }

func NormalizeConfig(c Config) (Config, error) {
	if c.Dialect != SQLite && c.Dialect != Postgres && c.Dialect != MySQL {
		return c, fmt.Errorf("%w: SQL dialect %q", states.ErrUnsupportedCapability, c.Dialect)
	}
	if c.SQLiteImmediate && c.Dialect != SQLite {
		return c, fmt.Errorf("%w: SQLiteImmediate is only valid for SQLite", states.ErrInvalidBinding)
	}
	if c.HistoryTable == "" {
		c.HistoryTable = "model_state_transitions"
	}
	if c.ReceiptsTable == "" {
		c.ReceiptsTable = "model_state_receipts"
	}
	if c.OutboxTable == "" {
		c.OutboxTable = "model_state_outbox"
	}
	seen := map[string]bool{}
	for _, name := range []string{c.HistoryTable, c.ReceiptsTable, c.OutboxTable} {
		if !validIdentifier(name) || seen[strings.ToLower(name)] {
			return c, fmt.Errorf("%w: auxiliary SQL table %q", states.ErrInvalidBinding, name)
		}
		seen[strings.ToLower(name)] = true
	}
	return c, nil
}
func (c Config) Validate() error { _, err := NormalizeConfig(c); return err }
func (c Config) quote(name string) string {
	if c.Dialect == MySQL {
		return "`" + name + "`"
	}
	return `"` + name + `"`
}
func (c Config) bind(query string) string {
	if c.Dialect != Postgres {
		return query
	}
	var b strings.Builder
	n := 0
	for _, r := range query {
		if r == '?' {
			n++
			fmt.Fprintf(&b, "$%d", n)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// DBTX is implemented by *sql.DB, *sql.Tx and Laravel Go's transaction-bound DB.
// Bind requires a transactional DBTX; passing a connection pool violates the
// transaction contract and cannot be detected through this interface.
type DBTX interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func validateAccess(b states.Binding, s states.Subject) error {
	if err := b.Validate(); err != nil {
		return err
	}
	for _, id := range append([]string{b.Table, b.IDColumn, b.StateColumn, b.VersionColumn}, b.DataColumns...) {
		if !validIdentifier(id) {
			return fmt.Errorf("%w: SQL identifier %q", states.ErrInvalidBinding, id)
		}
	}
	for _, id := range []string{b.TenantColumn, b.DeletedAtColumn} {
		if id != "" && !validIdentifier(id) {
			return fmt.Errorf("%w: SQL identifier %q", states.ErrInvalidBinding, id)
		}
	}
	if s.ID == "" || (b.TenantColumn != "" && s.TenantID == "") || (b.TenantColumn == "" && s.TenantID != "") {
		return fmt.Errorf("%w: invalid subject scope", states.ErrInvalidRequest)
	}
	return nil
}
func validateChanges(b states.Binding, patch states.Changes) error {
	allowed := make(map[string]bool, len(b.DataColumns))
	for _, v := range b.DataColumns {
		allowed[v] = true
	}
	for k := range patch {
		if !allowed[k] || k == b.IDColumn || k == b.StateColumn || k == b.VersionColumn || k == b.TenantColumn || k == b.DeletedAtColumn {
			return fmt.Errorf("%w: column %q is not writable", states.ErrInvalidBinding, k)
		}
	}
	return nil
}
func scope(bindingID, subjectType string, s states.Subject, field string) string {
	data, _ := json.Marshal([]string{bindingID, subjectType, s.TenantID, s.ID, field})
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}
func scopeFor(b states.Binding, s states.Subject) string {
	return scope(b.Identity(), b.SubjectType, s, b.StateColumn)
}
func keyHash(key string) string { h := sha256.Sum256([]byte(key)); return hex.EncodeToString(h[:]) }
func (c Config) where(b states.Binding, s states.Subject) (string, []any) {
	w := c.quote(b.IDColumn) + " = ?"
	args := []any{s.ID}
	if b.TenantColumn != "" {
		w += " AND " + c.quote(b.TenantColumn) + " = ?"
		args = append(args, s.TenantID)
	}
	if b.DeletedAtColumn != "" {
		w += " AND " + c.quote(b.DeletedAtColumn) + " IS NULL"
	}
	return w, args
}

func validBindingID(id string) bool {
	if len(id) != 64 || id != strings.ToLower(id) {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}
