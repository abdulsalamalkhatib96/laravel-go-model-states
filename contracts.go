package states

import (
	"context"
	"time"
)

// Subject is supplied by trusted application code. TenantID is mandatory when
// the binding has a tenant column; never copy it from untrusted request data.
type Subject struct {
	ID       string `json:"id"`
	TenantID string `json:"tenant_id"`
}

type Actor struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

// Binding fixes the SQL identifiers at application startup. DataColumns is an
// allowlist for snapshots and handler patches. A shared VersionColumn protects
// multiple state fields on the same model. Soft-deleted rows are always hidden.
type Binding struct {
	SubjectType     string
	Table           string
	IDColumn        string
	TenantColumn    string
	StateColumn     string
	VersionColumn   string
	DeletedAtColumn string
	DataColumns     []string
}

type Record struct {
	State   string
	Version int64
	Data    map[string]any
}

type Changes map[string]any

type Result struct {
	TransitionID       string       `json:"transition_id"`
	Machine            string       `json:"machine"`
	DefinitionRevision int          `json:"definition_revision"`
	SubjectType        string       `json:"subject_type"`
	BindingID          string       `json:"binding_id"`
	Subject            Subject      `json:"subject"`
	StateField         string       `json:"state_field"`
	Action             string       `json:"action"`
	From               string       `json:"from"`
	To                 string       `json:"to"`
	PreviousVersion    int64        `json:"previous_version"`
	NewVersion         int64        `json:"new_version"`
	OccurredAt         time.Time    `json:"occurred_at"`
	Replayed           bool         `json:"replayed"`
	Status             CommitStatus `json:"status"`
	// AfterCommitError reports notification failure without making the
	// committed transition itself fail. It is not part of persisted receipts.
	AfterCommitError error `json:"-"`
}

type CommitStatus string

const (
	Pending        CommitStatus = "pending"
	Committed      CommitStatus = "committed"
	OutcomeUnknown CommitStatus = "unknown"
)

type HistoryEntry struct {
	Result        Result            `json:"result"`
	Actor         Actor             `json:"actor"`
	Reason        string            `json:"reason,omitempty"`
	CorrelationID string            `json:"correlation_id,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// HistoryQuery uses version keyset pagination, newest first. BeforeVersion is
// exclusive; zero selects the most recent page. Limit is bounded to 1..100.
type HistoryQuery struct {
	BeforeVersion int64
	Limit         int
}

type Receipt struct {
	Key         string `json:"key"`
	Fingerprint string `json:"fingerprint"`
	Result      Result `json:"result"`
}

type Event struct {
	ID    string       `json:"id"`
	Type  string       `json:"type"`
	Entry HistoryEntry `json:"entry"`
}

const (
	TransitionCommitted = "model_states.transition_committed"
	StateChanged        = "model_states.state_changed"
)

// Tx keeps all effects on the same transactional connection. Atomic must use a
// savepoint (or equivalent) and discard newly registered callbacks on rollback.
// AfterCommit runs only after the outermost commit, never savepoint release.
// Implementations must reject use after completion and must not automatically
// retry handlers. Transaction objects are not safe for concurrent goroutines.
type Tx interface {
	Context() context.Context
	Load(context.Context, Binding, Subject, bool) (Record, error)
	CompareAndSwap(context.Context, Binding, Subject, Record, string, Changes) error
	FindReceipt(context.Context, Binding, Subject, string) (Receipt, bool, error)
	SaveReceipt(context.Context, Binding, Subject, Receipt) error
	AppendHistory(context.Context, HistoryEntry) error
	History(context.Context, Binding, Subject, HistoryQuery) ([]HistoryEntry, error)
	Atomic(context.Context, func(Tx) error) error
	AfterCommit(func(context.Context) error) error
}

// Transaction owns the actual commit boundary. A failed commit may be
// ambiguous: adapters return an error wrapping ErrOutcomeUnknown in that case.
type Transaction interface {
	Tx
	Commit(context.Context) error
	Rollback(context.Context) error
}

type Store interface {
	Begin(context.Context) (Transaction, error)
}

// TransactionalEventSink writes durable event data using this transaction.
// Delivery belongs to the application and is at least once, not exactly once.
type TransactionalEventSink interface {
	AppendEvent(context.Context, Tx, Event) error
}

type EventSinkFunc func(context.Context, Tx, Event) error

func (f EventSinkFunc) AppendEvent(ctx context.Context, tx Tx, e Event) error { return f(ctx, tx, e) }

type Access struct {
	Operation string
	Machine   string
	Binding   Binding
	Subject   Subject
	Actor     Actor
	Action    string
	Record    Record
}

// Authorizer must return ErrUnauthorized (or an Error with that Kind) for a
// business denial, and preserve operational errors. It also protects replays,
// history and receipt reads. A nil authorizer means application-level auth.
type Authorizer func(context.Context, Tx, Access) error

type Decision struct {
	Allowed bool
	Code    string
}

func Allow() Decision           { return Decision{Allowed: true} }
func Deny(code string) Decision { return Decision{Code: code} }

type Work[S ~string, A ~string, I any] struct {
	Tx      Tx
	Subject Subject
	Actor   Actor
	From    S
	To      S
	Action  A
	Input   I
	Record  Record
}

type Guard[S ~string, A ~string, I any] func(context.Context, Work[S, A, I]) (Decision, error)
type Handler[S ~string, A ~string, I any] func(context.Context, Work[S, A, I]) (Changes, error)

type Request[I any] struct {
	Subject         Subject
	ExpectedVersion int64
	IdempotencyKey  string
	Actor           Actor
	Input           I
	Reason          string
	CorrelationID   string
	Metadata        map[string]string
}

type RuntimeOptions struct {
	History     bool
	Idempotency bool
	Authorize   Authorizer
	EventSink   TransactionalEventSink
	Listener    func(context.Context, Event) error
	// ListenerError observes errors or panics after a successful commit. They
	// never turn a committed transition into a retryable execution failure.
	ListenerError    func(context.Context, Event, error)
	MetadataKeys     []string
	MaxMetadataBytes int
	Clock            func() time.Time
	NewID            func() (string, error)
}

type CommandOptions[S ~string, A ~string, I any] struct {
	Guards  []Guard[S, A, I]
	Handler Handler[S, A, I]
	// CloneInput is required only when default JSON cloning cannot preserve
	// the command's input semantics. It must return an independent deep copy.
	CloneInput func(I) (I, error)
	// Fingerprint optionally canonicalizes semantic input. The executor also
	// binds it to action, expected version and actor identity.
	Fingerprint func(I) ([]byte, error)
}

// PostCommitError reports callback failures after data was committed. Execute
// does not report these as failed transitions. Built-in listeners isolate them.
type PostCommitError struct{ Cause error }

func (e *PostCommitError) Error() string {
	return "model states: committed callback failed: " + e.Cause.Error()
}
func (e *PostCommitError) Unwrap() error { return e.Cause }
