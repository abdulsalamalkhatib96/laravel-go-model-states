// Package txcontext joins an operation's cancellation with a bound transaction.
package txcontext

import "context"

type values struct {
	context.Context
	bound context.Context
}

func (v values) Value(key any) any {
	if value := v.bound.Value(key); value != nil {
		return value
	}
	return v.Context.Value(key)
}

type merged struct {
	context.Context
	bound, operation context.Context
}

func (m merged) Err() error {
	if err := m.operation.Err(); err != nil {
		return err
	}
	if err := m.bound.Err(); err != nil {
		return err
	}
	return m.Context.Err()
}

// Merge preserves transaction-bound values, while observing cancellation and
// deadlines of both contexts. Operation values are a fallback for keys absent
// from the transaction context; they cannot replace its connection identity.
// Cleanup affects only the derived context, never the outer transaction.
func Merge(bound, operation context.Context) (context.Context, context.CancelFunc) {
	parent := values{Context: operation, bound: bound}
	var ctx context.Context
	var cancel context.CancelFunc
	if deadline, ok := bound.Deadline(); ok {
		ctx, cancel = context.WithDeadline(parent, deadline)
	} else {
		ctx, cancel = context.WithCancel(parent)
	}
	stop := context.AfterFunc(bound, cancel)
	if bound.Err() != nil {
		cancel()
	}
	return merged{Context: ctx, bound: bound, operation: operation}, func() { stop(); cancel() }
}
