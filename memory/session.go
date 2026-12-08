package memory

import (
	"context"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
)

// A session is valid only during its Atomic callback. In particular it does
// not expose Commit/Rollback, and retaining it cannot escape the savepoint's
// lifetime or register work after that scope has been released or discarded.
type session struct {
	parent *transaction
	ctx    context.Context
	closed bool
}

func (s *session) Context() context.Context { return s.ctx }
func (s *session) check(ctx context.Context) error {
	if s.closed {
		return states.ErrTransactionClosed
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	return s.parent.check(ctx)
}
func (s *session) Load(ctx context.Context, b states.Binding, subject states.Subject, lock bool) (states.Record, error) {
	if err := s.check(ctx); err != nil {
		return states.Record{}, err
	}
	return s.parent.Load(ctx, b, subject, lock)
}
func (s *session) CompareAndSwap(ctx context.Context, b states.Binding, subject states.Subject, record states.Record, next string, changes states.Changes) error {
	if err := s.check(ctx); err != nil {
		return err
	}
	return s.parent.CompareAndSwap(ctx, b, subject, record, next, changes)
}
func (s *session) FindReceipt(ctx context.Context, b states.Binding, subject states.Subject, key string) (states.Receipt, bool, error) {
	if err := s.check(ctx); err != nil {
		return states.Receipt{}, false, err
	}
	return s.parent.FindReceipt(ctx, b, subject, key)
}
func (s *session) SaveReceipt(ctx context.Context, b states.Binding, subject states.Subject, receipt states.Receipt) error {
	if err := s.check(ctx); err != nil {
		return err
	}
	return s.parent.SaveReceipt(ctx, b, subject, receipt)
}
func (s *session) AppendHistory(ctx context.Context, entry states.HistoryEntry) error {
	if err := s.check(ctx); err != nil {
		return err
	}
	return s.parent.AppendHistory(ctx, entry)
}
func (s *session) History(ctx context.Context, b states.Binding, subject states.Subject, query states.HistoryQuery) ([]states.HistoryEntry, error) {
	if err := s.check(ctx); err != nil {
		return nil, err
	}
	return s.parent.History(ctx, b, subject, query)
}
func (s *session) AfterCommit(callback func(context.Context) error) error {
	if err := s.check(s.ctx); err != nil {
		return err
	}
	return s.parent.AfterCommit(callback)
}
func (s *session) Atomic(ctx context.Context, callback func(states.Tx) error) error {
	if err := s.check(ctx); err != nil {
		return err
	}
	return s.parent.atomic(s.ctx, ctx, callback)
}

var _ states.Tx = (*session)(nil)
