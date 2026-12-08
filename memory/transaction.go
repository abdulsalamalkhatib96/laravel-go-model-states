package memory

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/internal/txcontext"
)

type transaction struct {
	store       *Store
	ctx         context.Context
	locks       map[rowKey]*rowSlot
	working     map[rowKey]*rowData
	scopes      map[identity]rowKey
	callbacks   []func(context.Context) error
	closed      bool
	atomicDepth int
}

func (t *transaction) Context() context.Context { return t.ctx }

func (t *transaction) check(ctx context.Context) error {
	if t.closed {
		return states.ErrTransactionClosed
	}
	if ctx == nil {
		return fmt.Errorf("%w: nil context", states.ErrInvalidRequest)
	}
	if err := t.ctx.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

func (t *transaction) row(ctx context.Context, b states.Binding, subject states.Subject) (*rowData, error) {
	if err := t.check(ctx); err != nil {
		return nil, err
	}
	if err := validate(b, subject); err != nil {
		return nil, err
	}
	key := makeKey(b, subject)
	scope := identity{makeScope(b), subject}
	if other, exists := t.scopes[scope]; exists && other != key {
		return nil, fmt.Errorf("%w: subject type maps to multiple physical rows", states.ErrInvalidBinding)
	}
	if _, locked := t.locks[key]; !locked {
		slot := t.store.slot(key)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.ctx.Done():
			return nil, t.ctx.Err()
		case <-slot.lock:
		}
		if err := t.check(ctx); err != nil {
			slot.lock <- struct{}{}
			return nil, err
		}
		t.locks[key] = slot
	}
	row, exists := t.working[key]
	if !exists {
		row = copyRow(t.store.committed(t.locks[key]))
		t.working[key] = row
	}
	t.scopes[scope] = key
	if row == nil {
		return nil, states.ErrNotFound
	}
	if b.DeletedAtColumn != "" && row.values[b.DeletedAtColumn] != nil {
		return nil, states.ErrNotFound
	}
	return row, nil
}

// The reference store acquires row locks for reads too, providing repeatable
// snapshots without an MVCC implementation. Independent rows remain concurrent.
func (t *transaction) Load(ctx context.Context, b states.Binding, subject states.Subject, _ bool) (states.Record, error) {
	row, err := t.row(ctx, b, subject)
	if err != nil {
		return states.Record{}, err
	}
	return recordFrom(row, b)
}

func (t *transaction) CompareAndSwap(ctx context.Context, b states.Binding, subject states.Subject, previous states.Record, next string, changes states.Changes) error {
	if err := b.ValidateChanges(changes); err != nil {
		return err
	}
	if next == "" {
		return fmt.Errorf("%w: empty target state", states.ErrInvalidRequest)
	}
	row, err := t.row(ctx, b, subject)
	if err != nil {
		return err
	}
	current, err := recordFrom(row, b)
	if err != nil {
		return err
	}
	if current.Version != previous.Version || current.State != previous.State {
		return states.ErrVersionConflict
	}
	if current.Version == math.MaxInt64 {
		return fmt.Errorf("%w: version overflow", states.ErrInvalidRequest)
	}
	patch := (states.Record{Data: map[string]any(changes)}).Clone().Data
	row.values[b.StateColumn] = next
	row.values[b.VersionColumn] = current.Version + 1
	for column, value := range patch {
		row.values[column] = value
	}
	return nil
}

func (t *transaction) FindReceipt(ctx context.Context, b states.Binding, subject states.Subject, key string) (states.Receipt, bool, error) {
	row, err := t.row(ctx, b, subject)
	if err != nil {
		return states.Receipt{}, false, err
	}
	receipt, found := row.receipts[makeScope(b)][key]
	return receipt, found, nil
}

func (t *transaction) SaveReceipt(ctx context.Context, b states.Binding, subject states.Subject, receipt states.Receipt) error {
	if receipt.Key == "" || len(receipt.Key) > 200 || receipt.Fingerprint == "" || receipt.Result.BindingID != b.Identity() || receipt.Result.Subject != subject || receipt.Result.SubjectType != b.SubjectType || receipt.Result.StateField != b.StateColumn {
		return fmt.Errorf("%w: invalid receipt or binding scope", states.ErrInvalidRequest)
	}
	row, err := t.row(ctx, b, subject)
	if err != nil {
		return err
	}
	scope := makeScope(b)
	if row.receipts[scope] == nil {
		row.receipts[scope] = map[string]states.Receipt{}
	}
	if _, exists := row.receipts[scope][receipt.Key]; exists {
		return states.ErrIdempotencyConflict
	}
	row.receipts[scope][receipt.Key] = receipt
	return nil
}

func (t *transaction) AppendHistory(ctx context.Context, entry states.HistoryEntry) error {
	if err := t.check(ctx); err != nil {
		return err
	}
	if entry.Result.TransitionID == "" || entry.Result.BindingID == "" {
		return fmt.Errorf("%w: missing transition identifier or binding identity", states.ErrInvalidRequest)
	}
	scope := scopeKey{entry.Result.BindingID, entry.Result.SubjectType, entry.Result.StateField}
	key, found := t.scopes[identity{scope, entry.Result.Subject}]
	if !found {
		return fmt.Errorf("%w: history subject must be loaded in this transaction", states.ErrInvalidRequest)
	}
	row := t.working[key]
	if row == nil {
		return states.ErrNotFound
	}
	for _, entries := range row.history {
		for _, existing := range entries {
			if existing.Result.TransitionID == entry.Result.TransitionID {
				return fmt.Errorf("%w: duplicate transition identifier", states.ErrInvalidRequest)
			}
		}
	}
	row.history[scope] = append(row.history[scope], copyEntry(entry))
	return nil
}

func (t *transaction) History(ctx context.Context, b states.Binding, subject states.Subject, q states.HistoryQuery) ([]states.HistoryEntry, error) {
	if q.Limit == 0 {
		q.Limit = 50
	}
	if q.Limit < 1 || q.Limit > 100 || q.BeforeVersion < 0 {
		return nil, fmt.Errorf("%w: invalid history page", states.ErrInvalidRequest)
	}
	row, err := t.row(ctx, b, subject)
	if err != nil {
		return nil, err
	}
	entries := row.history[makeScope(b)]
	out := make([]states.HistoryEntry, 0, len(entries))
	for _, entry := range entries {
		if q.BeforeVersion == 0 || entry.Result.NewVersion < q.BeforeVersion {
			out = append(out, copyEntry(entry))
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Result.NewVersion > out[j].Result.NewVersion })
	if len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

func (t *transaction) AfterCommit(callback func(context.Context) error) error {
	if err := t.check(t.ctx); err != nil {
		return err
	}
	if callback == nil {
		return fmt.Errorf("%w: nil callback", states.ErrInvalidRequest)
	}
	t.callbacks = append(t.callbacks, callback)
	return nil
}

// Atomic restores staged writes and callbacks on an error or panic. Acquired
// row locks remain held until the outer transaction completes, like savepoints.
func (t *transaction) Atomic(ctx context.Context, callback func(states.Tx) error) error {
	return t.atomic(t.ctx, ctx, callback)
}

func (t *transaction) atomic(bound, operation context.Context, callback func(states.Tx) error) (err error) {
	if err = t.check(operation); err != nil {
		return err
	}
	if callback == nil {
		return fmt.Errorf("%w: nil atomic callback", states.ErrInvalidRequest)
	}
	ctx, cancel := txcontext.Merge(bound, operation)
	defer cancel()
	child := &session{parent: t, ctx: ctx}
	snapshot := make(map[rowKey]*rowData, len(t.working))
	for key, row := range t.working {
		snapshot[key] = copyRow(row)
	}
	callbackCount := len(t.callbacks)
	t.atomicDepth++
	defer func() {
		child.closed = true
		t.atomicDepth--
		if panicValue := recover(); panicValue != nil {
			t.working = snapshot
			t.callbacks = t.callbacks[:callbackCount]
			panic(panicValue)
		}
		if err != nil {
			t.working = snapshot
			t.callbacks = t.callbacks[:callbackCount]
		}
	}()
	err = callback(child)
	if err == nil {
		err = t.check(ctx)
	}
	return err
}

func (t *transaction) close() {
	t.closed = true
	for _, slot := range t.locks {
		slot.lock <- struct{}{}
	}
	t.locks = nil
	t.working = nil
	t.scopes = nil
	t.callbacks = nil
}

func (t *transaction) Rollback(context.Context) error {
	if t.closed {
		return states.ErrTransactionClosed
	}
	if t.atomicDepth > 0 {
		return fmt.Errorf("%w: rollback inside atomic callback", states.ErrUnsupportedCapability)
	}
	t.close()
	return nil
}

func (t *transaction) Commit(ctx context.Context) error {
	if t.closed {
		return states.ErrTransactionClosed
	}
	if t.atomicDepth > 0 {
		return fmt.Errorf("%w: commit inside atomic callback", states.ErrUnsupportedCapability)
	}
	if err := t.check(ctx); err != nil {
		t.close()
		return err
	}
	// Prepare copies outside the store-wide lock. Publication itself is atomic
	// across every row held by this transaction.
	prepared := make(map[rowKey]*rowData, len(t.working))
	ids := make(map[string]rowKey)
	for key, row := range t.working {
		if row == nil {
			continue
		}
		prepared[key] = copyRow(row)
		for _, entries := range row.history {
			for _, entry := range entries {
				id := entry.Result.TransitionID
				if other, exists := ids[id]; exists && other != key {
					t.close()
					return fmt.Errorf("%w: duplicate transition identifier", states.ErrInvalidRequest)
				}
				ids[id] = key
			}
		}
	}
	t.store.mu.Lock()
	for id, key := range ids {
		if existing, found := t.store.historyIDs[id]; found && existing != key {
			t.store.mu.Unlock()
			t.close()
			return fmt.Errorf("%w: duplicate transition identifier", states.ErrInvalidRequest)
		}
	}
	for key, row := range prepared {
		t.locks[key].committed = row
	}
	for id, key := range ids {
		t.store.historyIDs[id] = key
	}
	t.store.mu.Unlock()
	callbacks := append([]func(context.Context) error(nil), t.callbacks...)
	t.close()
	var callbackErrors []error
	for _, callback := range callbacks {
		if err := callAfterCommit(context.WithoutCancel(t.ctx), callback); err != nil {
			callbackErrors = append(callbackErrors, err)
		}
	}
	if len(callbackErrors) > 0 {
		return &states.PostCommitError{Cause: errors.Join(callbackErrors...)}
	}
	return nil
}

func callAfterCommit(ctx context.Context, callback func(context.Context) error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("after-commit callback panicked: %v", value)
		}
	}()
	return callback(ctx)
}

var _ states.Transaction = (*transaction)(nil)
