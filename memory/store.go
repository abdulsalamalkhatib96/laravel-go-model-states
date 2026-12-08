// Package memory provides an isolated transactional reference store for tests
// and examples. It is not durable and must not be used as production storage.
package memory

import (
	"context"
	"fmt"
	"reflect"
	"sync"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
)

type rowKey struct{ table, tenantColumn, tenantID, idColumn, id string }
type scopeKey struct{ bindingID, subjectType, stateField string }
type identity struct {
	scope   scopeKey
	subject states.Subject
}

type rowData struct {
	values   map[string]any
	history  map[scopeKey][]states.HistoryEntry
	receipts map[scopeKey]map[string]states.Receipt
}

type rowSlot struct {
	lock chan struct{}
	// committed is immutable once published under Store.mu.
	committed *rowData
}

// Store has short map locks and independent, cancellable transaction locks for
// each physical row. User callbacks never run with Store.mu locked.
type Store struct {
	mu         sync.Mutex
	rows       map[rowKey]*rowSlot
	historyIDs map[string]rowKey
}

func New() *Store {
	return &Store{rows: make(map[rowKey]*rowSlot), historyIDs: make(map[string]rowKey)}
}

func makeKey(b states.Binding, s states.Subject) rowKey {
	return rowKey{b.Table, b.TenantColumn, s.TenantID, b.IDColumn, s.ID}
}
func makeScope(b states.Binding) scopeKey {
	return scopeKey{b.Identity(), b.SubjectType, b.StateColumn}
}

func validate(b states.Binding, s states.Subject) error {
	if err := b.Validate(); err != nil {
		return err
	}
	return b.ValidateSubject(s)
}

func (s *Store) slot(key rowKey) *rowSlot {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rows == nil {
		s.rows = make(map[rowKey]*rowSlot)
	}
	if s.historyIDs == nil {
		s.historyIDs = make(map[string]rowKey)
	}
	if slot := s.rows[key]; slot != nil {
		return slot
	}
	slot := &rowSlot{lock: make(chan struct{}, 1)}
	slot.lock <- struct{}{}
	s.rows[key] = slot
	return slot
}

func (s *Store) committed(slot *rowSlot) *rowData {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slot.committed
}

// Put seeds or updates a fixture. It merges this binding's state and supplied
// data into the physical row, replacing its shared version. It waits for active
// transactions on that row; use transaction APIs for application mutations.
func (s *Store) Put(b states.Binding, subject states.Subject, record states.Record) error {
	if s == nil {
		return fmt.Errorf("%w: nil memory store", states.ErrInvalidRequest)
	}
	if err := validate(b, subject); err != nil {
		return err
	}
	if record.Version < 0 {
		return fmt.Errorf("%w: negative version", states.ErrInvalidRequest)
	}
	if err := b.ValidateChanges(states.Changes(record.Data)); err != nil {
		return err
	}
	slot := s.slot(makeKey(b, subject))
	<-slot.lock
	defer func() { slot.lock <- struct{}{} }()
	row := copyRow(s.committed(slot))
	if row == nil {
		row = newRow()
	}
	copy := record.Clone()
	row.values[b.StateColumn] = copy.State
	row.values[b.VersionColumn] = copy.Version
	for column, value := range copy.Data {
		row.values[column] = value
	}
	s.mu.Lock()
	slot.committed = row
	s.mu.Unlock()
	return nil
}

// Get returns an independent snapshot of committed data. It never exposes the
// pending contents of a transaction, including one currently locking the row.
func (s *Store) Get(b states.Binding, subject states.Subject) (states.Record, error) {
	if s == nil {
		return states.Record{}, fmt.Errorf("%w: nil memory store", states.ErrInvalidRequest)
	}
	if err := validate(b, subject); err != nil {
		return states.Record{}, err
	}
	s.mu.Lock()
	slot := s.rows[makeKey(b, subject)]
	var row *rowData
	if slot != nil {
		row = slot.committed
	}
	s.mu.Unlock()
	return recordFrom(row, b)
}

func (s *Store) Begin(ctx context.Context) (states.Transaction, error) {
	if s == nil || ctx == nil {
		return nil, fmt.Errorf("%w: store and context are required", states.ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &transaction{store: s, ctx: ctx, locks: make(map[rowKey]*rowSlot), working: make(map[rowKey]*rowData), scopes: make(map[identity]rowKey)}, nil
}

func newRow() *rowData {
	return &rowData{values: map[string]any{}, history: map[scopeKey][]states.HistoryEntry{}, receipts: map[scopeKey]map[string]states.Receipt{}}
}

func copyEntry(entry states.HistoryEntry) states.HistoryEntry {
	if entry.Metadata != nil {
		copy := make(map[string]string, len(entry.Metadata))
		for key, value := range entry.Metadata {
			copy[key] = value
		}
		entry.Metadata = copy
	}
	return entry
}

func copyRow(row *rowData) *rowData {
	if row == nil {
		return nil
	}
	copy := newRow()
	copy.values = (states.Record{Data: row.values}).Clone().Data
	for scope, entries := range row.history {
		copy.history[scope] = make([]states.HistoryEntry, len(entries))
		for i, entry := range entries {
			copy.history[scope][i] = copyEntry(entry)
		}
	}
	for scope, receipts := range row.receipts {
		copy.receipts[scope] = make(map[string]states.Receipt, len(receipts))
		for key, receipt := range receipts {
			copy.receipts[scope][key] = receipt
		}
	}
	return copy
}

func recordFrom(row *rowData, b states.Binding) (states.Record, error) {
	if row == nil {
		return states.Record{}, states.ErrNotFound
	}
	if b.DeletedAtColumn != "" && row.values[b.DeletedAtColumn] != nil {
		return states.Record{}, states.ErrNotFound
	}
	version, ok := row.values[b.VersionColumn].(int64)
	if !ok || version < 0 {
		return states.Record{}, fmt.Errorf("%w: missing or invalid version column %q", states.ErrInvalidBinding, b.VersionColumn)
	}
	var state string
	if raw := row.values[b.StateColumn]; raw != nil {
		value := reflect.ValueOf(raw)
		if value.Kind() == reflect.String {
			state = value.String()
		} else if bytes, ok := raw.([]byte); ok {
			state = string(bytes)
		} else {
			return states.Record{}, fmt.Errorf("%w: state column must contain text", states.ErrUnknownState)
		}
	}
	data := make(map[string]any, len(b.DataColumns))
	for _, column := range b.DataColumns {
		data[column] = row.values[column]
	}
	return (states.Record{State: state, Version: version, Data: data}).Clone(), nil
}

var _ states.Store = (*Store)(nil)
