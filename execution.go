package states

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"
)

// Execute owns the transaction. A nil error means a committed transition (or
// an authorized replay). On an uncertain commit, the result identifies the
// attempted transition and the error wraps ErrOutcomeUnknown; recover by key.
func Execute[S ~string, A ~string, I any](ctx context.Context, r *Runtime[S, A], command Command[S, A, I], request Request[I]) (Result, error) {
	prepared, err := prepare(r, command, request)
	if err != nil {
		return Result{}, err
	}
	tx, err := r.store.Begin(ctx)
	if err != nil {
		return Result{}, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	result, err := executeIn(tx.Context(), r, tx, command, prepared)
	if err != nil {
		return Result{}, err
	}
	if result.Replayed {
		result.Status = Committed
		return result, nil
	}
	if err = tx.Commit(ctx); err != nil {
		var post *PostCommitError
		if errors.As(err, &post) {
			result.Status = Committed
			result.AfterCommitError = post.Cause
			return result, nil
		}
		if !errors.Is(err, ErrOutcomeUnknown) && (errors.Is(err, ErrTransactionDoomed) || errors.Is(err, ErrTransactionClosed) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return Result{}, err
		}
		result.Status = OutcomeUnknown
		if errors.Is(err, ErrOutcomeUnknown) {
			return result, err
		}
		return result, &Error{Kind: ErrOutcomeUnknown, Op: "commit", Cause: err}
	}
	result.Status = Committed
	return result, nil
}

// ExecuteInTransaction isolates this command in a savepoint. Its result stays
// Pending until the owner commits the outer transaction. If the caller ignores
// an execution error, no partial writes or success callbacks from that command
// remain. A savepoint release is never treated as a committed transition.
func ExecuteInTransaction[S ~string, A ~string, I any](ctx context.Context, r *Runtime[S, A], tx Tx, command Command[S, A, I], request Request[I]) (Result, error) {
	prepared, err := prepare(r, command, request)
	if err != nil {
		return Result{}, err
	}
	if tx == nil {
		return Result{}, fmt.Errorf("%w: nil transaction", ErrInvalidRequest)
	}
	var result Result
	err = tx.Atomic(ctx, func(inner Tx) error {
		var innerErr error
		result, innerErr = executeIn(inner.Context(), r, inner, command, prepared)
		return innerErr
	})
	if err != nil {
		return Result{}, err
	}
	result.Status = Pending
	return result, nil
}

type CheckResult struct {
	Allowed bool
	Code    string
	From    string
	To      string
	Version int64
}

// Check is an advisory, read-only evaluation. Execute always repeats the
// checks against freshly loaded, locked data inside its own transaction.
func Check[S ~string, A ~string, I any](ctx context.Context, r *Runtime[S, A], command Command[S, A, I], request Request[I]) (CheckResult, error) {
	prepared, err := prepare(r, command, request)
	if err != nil {
		return CheckResult{}, err
	}
	tx, err := r.store.Begin(ctx)
	if err != nil {
		return CheckResult{}, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	record, err := tx.Load(tx.Context(), r.binding, prepared.request.Subject, false)
	if err != nil {
		return CheckResult{}, err
	}
	if err = r.authorize(tx.Context(), tx, "check", prepared.request.Subject, prepared.request.Actor, string(command.action), record); err != nil {
		return CheckResult{}, err
	}
	edge, err := eligible(r, command, prepared.request, record)
	if err != nil {
		return CheckResult{}, err
	}
	result := CheckResult{From: record.State, To: string(edge.To), Version: record.Version}
	err = runGuards(tx.Context(), tx, command, prepared.request, record, edge)
	if err != nil {
		var detail *Error
		if errors.Is(err, ErrGuardRejected) && errors.As(err, &detail) {
			result.Code = detail.Code
			return result, nil
		}
		return result, err
	}
	result.Allowed = true
	return result, nil
}

type preparedRequest[I any] struct {
	request     Request[I]
	fingerprint string
	metadata    map[string]string
}

func prepare[S ~string, A ~string, I any](r *Runtime[S, A], command Command[S, A, I], request Request[I]) (preparedRequest[I], error) {
	var out preparedRequest[I]
	if r == nil || command.machine != r.machine || command.machine == nil {
		return out, fmt.Errorf("%w: command belongs to a different runtime machine", ErrInvalidRequest)
	}
	if err := r.binding.ValidateSubject(request.Subject); err != nil {
		return out, err
	}
	if request.ExpectedVersion < 0 || request.ExpectedVersion == math.MaxInt64 {
		return out, fmt.Errorf("%w: invalid expected version", ErrInvalidRequest)
	}
	if len(request.IdempotencyKey) > 200 || !utf8.ValidString(request.IdempotencyKey) {
		return out, fmt.Errorf("%w: invalid idempotency key", ErrInvalidRequest)
	}
	if request.IdempotencyKey != "" && !r.options.Idempotency {
		return out, fmt.Errorf("%w: idempotency disabled", ErrUnsupportedCapability)
	}
	if len(request.Actor.ID) > 200 || len(request.Actor.Type) > 128 || len(request.Reason) > 4096 || len(request.CorrelationID) > 200 {
		return out, fmt.Errorf("%w: actor or audit context too long", ErrInvalidRequest)
	}
	if !utf8.ValidString(request.Actor.ID) || !utf8.ValidString(request.Actor.Type) || !utf8.ValidString(request.Reason) || !utf8.ValidString(request.CorrelationID) {
		return out, fmt.Errorf("%w: actor and audit context must be valid UTF-8", ErrInvalidRequest)
	}
	input, err := command.options.CloneInput(request.Input)
	if err != nil {
		return out, &Error{Kind: ErrInvalidRequest, Op: "clone input", Cause: err}
	}
	request.Input = input
	metadata, err := r.metadata(request.Metadata)
	if err != nil {
		return out, err
	}
	request.Metadata = cloneStrings(metadata)
	if request.IdempotencyKey != "" {
		// Fingerprinting must not mutate the independent working input either.
		fingerprintInput, cloneErr := command.options.CloneInput(input)
		if cloneErr != nil {
			return out, cloneErr
		}
		semantic, fpErr := command.options.Fingerprint(fingerprintInput)
		if fpErr != nil {
			return out, &Error{Kind: ErrInvalidRequest, Op: "fingerprint", Cause: fpErr}
		}
		encoded, marshalErr := json.Marshal(struct {
			Machine, Action string
			Version         int64
			Actor           Actor
			Reason          string
			Input           []byte
		}{r.Name(), string(command.action), request.ExpectedVersion, request.Actor, request.Reason, semantic})
		if marshalErr != nil {
			return out, marshalErr
		}
		sum := sha256.Sum256(encoded)
		out.fingerprint = hex.EncodeToString(sum[:])
	}
	out.request = request
	out.metadata = metadata
	return out, nil
}

func eligible[S ~string, A ~string, I any](r *Runtime[S, A], command Command[S, A, I], request Request[I], record Record) (Edge[S, A], error) {
	if record.Version < 0 || record.Version == math.MaxInt64 {
		return Edge[S, A]{}, fmt.Errorf("%w: stored version is invalid", ErrInvalidRequest)
	}
	state, err := r.machine.ParseState(record.State)
	if err != nil {
		return Edge[S, A]{}, err
	}
	if record.Version != request.ExpectedVersion {
		return Edge[S, A]{}, ErrVersionConflict
	}
	return r.machine.Edge(state, command.action)
}

func workFor[S ~string, A ~string, I any](tx Tx, command Command[S, A, I], request Request[I], record Record, edge Edge[S, A]) (Work[S, A, I], error) {
	input, err := command.options.CloneInput(request.Input)
	if err != nil {
		return Work[S, A, I]{}, err
	}
	return Work[S, A, I]{Tx: tx, Subject: request.Subject, Actor: request.Actor, From: edge.From, To: edge.To, Action: edge.Action, Input: input, Record: record.Clone()}, nil
}

func runGuards[S ~string, A ~string, I any](ctx context.Context, tx Tx, command Command[S, A, I], request Request[I], record Record, edge Edge[S, A]) error {
	for _, guard := range command.options.Guards {
		work, err := workFor(tx, command, request, record, edge)
		if err != nil {
			return err
		}
		decision, err := guard(ctx, work)
		if err != nil {
			return &Error{Op: "guard", Cause: err}
		}
		if !decision.Allowed {
			return &Error{Kind: ErrGuardRejected, Op: "guard", Code: decision.Code}
		}
	}
	return nil
}

func executeIn[S ~string, A ~string, I any](ctx context.Context, r *Runtime[S, A], tx Tx, command Command[S, A, I], p preparedRequest[I]) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	req := p.request
	record, err := tx.Load(ctx, r.binding, req.Subject, true)
	if err != nil {
		return Result{}, err
	}
	if err = r.authorize(ctx, tx, "execute", req.Subject, req.Actor, string(command.action), record); err != nil {
		return Result{}, err
	}
	if req.IdempotencyKey != "" {
		receipt, found, findErr := tx.FindReceipt(ctx, r.binding, req.Subject, req.IdempotencyKey)
		if findErr != nil {
			return Result{}, findErr
		}
		if found {
			if receipt.Fingerprint != p.fingerprint {
				return Result{}, ErrIdempotencyConflict
			}
			if err = r.authorize(ctx, tx, "replay", req.Subject, req.Actor, string(command.action), record); err != nil {
				return Result{}, err
			}
			result := receipt.Result
			result.Replayed = true
			return result, nil
		}
	}
	edge, err := eligible(r, command, req, record)
	if err != nil {
		return Result{}, err
	}
	if err = runGuards(ctx, tx, command, req, record, edge); err != nil {
		return Result{}, err
	}
	if err = ctx.Err(); err != nil {
		return Result{}, err
	}
	changes := Changes{}
	if command.options.Handler != nil {
		work, workErr := workFor(tx, command, req, record, edge)
		if workErr != nil {
			return Result{}, workErr
		}
		changes, err = command.options.Handler(ctx, work)
		if err != nil {
			return Result{}, &Error{Op: "handler", Cause: err}
		}
	}
	if err = r.binding.ValidateChanges(changes); err != nil {
		return Result{}, err
	}
	if err = ctx.Err(); err != nil {
		return Result{}, err
	}
	if err = tx.CompareAndSwap(ctx, r.binding, req.Subject, record, string(edge.To), changes); err != nil {
		return Result{}, err
	}
	id, err := r.options.NewID()
	if err != nil {
		return Result{}, err
	}
	if id == "" || len(id) > 128 || !utf8.ValidString(id) {
		return Result{}, fmt.Errorf("%w: invalid generated transition ID", ErrInvalidRequest)
	}
	result := Result{TransitionID: id, Machine: r.Name(), DefinitionRevision: r.Revision(), SubjectType: r.binding.SubjectType, BindingID: r.binding.Identity(), Subject: req.Subject, StateField: r.binding.StateColumn, Action: string(command.action), From: record.State, To: string(edge.To), PreviousVersion: record.Version, NewVersion: record.Version + 1, OccurredAt: r.options.Clock().UTC(), Status: Committed}
	entry := HistoryEntry{Result: result, Actor: req.Actor, Reason: req.Reason, CorrelationID: req.CorrelationID, Metadata: cloneStrings(p.metadata)}
	if r.options.History {
		if err = tx.AppendHistory(ctx, cloneEntry(entry)); err != nil {
			return Result{}, err
		}
	}
	events := []Event{{ID: id + ":transition", Type: TransitionCommitted, Entry: cloneEntry(entry)}}
	if result.From != result.To {
		events = append(events, Event{ID: id + ":state", Type: StateChanged, Entry: cloneEntry(entry)})
	}
	for _, event := range events {
		if r.options.EventSink != nil {
			if err = r.options.EventSink.AppendEvent(ctx, tx, cloneEvent(event)); err != nil {
				return Result{}, err
			}
		}
	}
	if req.IdempotencyKey != "" {
		if err = tx.SaveReceipt(ctx, r.binding, req.Subject, Receipt{Key: req.IdempotencyKey, Fingerprint: p.fingerprint, Result: result}); err != nil {
			return Result{}, err
		}
	}
	if r.options.Listener != nil {
		// One callback keeps best-effort event delivery consistent across
		// frameworks that stop their callback queue on the first error.
		captured := make([]Event, len(events))
		for i, event := range events {
			captured[i] = cloneEvent(event)
		}
		if err = tx.AfterCommit(func(committedCtx context.Context) error {
			var failures []error
			for _, event := range captured {
				if notifyErr := r.notify(committedCtx, event); notifyErr != nil {
					failures = append(failures, notifyErr)
				}
			}
			return errors.Join(failures...)
		}); err != nil {
			return Result{}, err
		}
	}
	return result, nil
}

func (r *Runtime[S, A]) notify(ctx context.Context, event Event) error {
	var listenerErr error
	func() {
		defer func() {
			if p := recover(); p != nil {
				listenerErr = fmt.Errorf("listener panic: %v", p)
			}
		}()
		listenerErr = r.options.Listener(ctx, cloneEvent(event))
	}()
	if listenerErr != nil && r.options.ListenerError != nil {
		// Diagnostics must not change the outcome of an already committed write.
		func() { defer func() { _ = recover() }(); r.options.ListenerError(ctx, cloneEvent(event), listenerErr) }()
	}
	return listenerErr
}
