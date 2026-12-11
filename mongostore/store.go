// Package mongostore is an optional MongoDB replica-set storage adapter.
package mongostore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// Config uses one application-owned database. ObjectID selects BSON ObjectIDs
// for Subject.ID; otherwise _id is a string. Tenant IDs are always strings.
type Config struct {
	ObjectID          bool
	HistoryCollection string
	ReceiptCollection string
	OutboxCollection  string
}

type Store struct {
	db  *mongo.Database
	cfg Config
}

func New(db *mongo.Database, cfg Config) (*Store, error) {
	if db == nil {
		return nil, states.ErrInvalidBinding
	}
	if cfg.HistoryCollection == "" {
		cfg.HistoryCollection = "model_states_history"
	}
	if cfg.ReceiptCollection == "" {
		cfg.ReceiptCollection = "model_states_receipts"
	}
	if cfg.OutboxCollection == "" {
		cfg.OutboxCollection = "model_states_outbox"
	}
	seen := map[string]bool{}
	for _, name := range []string{cfg.HistoryCollection, cfg.ReceiptCollection, cfg.OutboxCollection} {
		key := strings.ToLower(name)
		if !states.ValidIdentifier(name) || seen[key] {
			return nil, states.ErrInvalidBinding
		}
		seen[key] = true
	}
	return &Store{db: db, cfg: cfg}, nil
}

// Migrate creates the auxiliary collections/indexes outside transactions.
// Run it during deployment before serving requests.
func (s *Store) Migrate(ctx context.Context) error {
	if mongo.SessionFromContext(ctx) != nil {
		return states.ErrUnsupportedCapability
	}
	_, err := s.db.Collection(s.cfg.HistoryCollection).Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "scope", Value: 1}, {Key: "version", Value: -1}},
		Options: options.Index().SetName("scope_version").SetUnique(true),
	})
	if err != nil {
		return err
	}
	_, err = s.db.Collection(s.cfg.ReceiptCollection).Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "scope", Value: 1}},
		Options: options.Index().SetName("scope_lookup"),
	})
	if err != nil {
		return err
	}
	_, err = s.db.Collection(s.cfg.OutboxCollection).Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "published_at", Value: 1}, {Key: "occurred_at", Value: 1}, {Key: "_id", Value: 1}},
		Options: options.Index().SetName("pending_order"),
	})
	return err
}

func (s *Store) filter(b states.Binding, subject states.Subject) (bson.D, error) {
	if err := b.Validate(); err != nil {
		return nil, err
	}
	if err := b.ValidateSubject(subject); err != nil {
		return nil, err
	}
	// Requiring the globally unique _id avoids arbitrary first-match updates.
	if b.IDColumn != "_id" {
		return nil, fmt.Errorf("%w: MongoDB requires _id", states.ErrInvalidBinding)
	}
	for _, reserved := range []string{s.cfg.HistoryCollection, s.cfg.ReceiptCollection, s.cfg.OutboxCollection} {
		if strings.EqualFold(reserved, b.Table) {
			return nil, states.ErrInvalidBinding
		}
	}
	var id any = subject.ID
	if s.cfg.ObjectID {
		value, err := bson.ObjectIDFromHex(subject.ID)
		if err != nil || value.Hex() != subject.ID {
			return nil, states.ErrInvalidRequest
		}
		id = value
	}
	filter := bson.D{{Key: "_id", Value: id}}
	if b.TenantColumn != "" {
		filter = append(filter, bson.E{Key: b.TenantColumn, Value: subject.TenantID})
	}
	if b.DeletedAtColumn != "" {
		filter = append(filter, bson.E{Key: b.DeletedAtColumn, Value: nil})
	}
	return filter, nil
}

func hash(parts ...string) string {
	raw, _ := json.Marshal(parts)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func scopeID(b states.Binding, subject states.Subject) string {
	return hash(b.Identity(), b.SubjectType, subject.TenantID, subject.ID, b.StateColumn)
}

func resultScope(result states.Result) string {
	return hash(result.BindingID, result.SubjectType, result.Subject.TenantID, result.Subject.ID, result.StateField)
}

func matchResult(result states.Result, b states.Binding, subject states.Subject) bool {
	return result.Subject == subject && result.BindingID == b.Identity() &&
		result.SubjectType == b.SubjectType && result.StateField == b.StateColumn
}

func (s *Store) Begin(ctx context.Context) (states.Transaction, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mongo.SessionFromContext(ctx) != nil {
		return nil, fmt.Errorf("%w: nested MongoDB session", states.ErrUnsupportedCapability)
	}
	session, err := s.db.Client().StartSession()
	if err != nil {
		return nil, err
	}
	if err := session.StartTransaction(options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary())); err != nil {
		session.EndSession(ctx)
		return nil, err
	}
	return &Transaction{store: s, session: session, ctx: mongo.NewSessionContext(ctx, session), original: ctx, loaded: make(map[string]states.Binding)}, nil
}

type Transaction struct {
	store     *Store
	session   *mongo.Session
	ctx       context.Context
	original  context.Context
	closed    bool
	loaded    map[string]states.Binding
	callbacks []func(context.Context) error
}

func (t *Transaction) Context() context.Context { return t.ctx }

func (t *Transaction) check() error {
	if t.closed {
		return states.ErrTransactionClosed
	}
	return t.ctx.Err()
}

// op accepts only this session's context (or a derivative), so a repository
// operation cannot silently execute outside the owned transaction.
func (t *Transaction) op(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := t.check(); err != nil {
		return nil, nil, err
	}
	if ctx == nil || mongo.SessionFromContext(ctx) != t.session {
		return nil, nil, states.ErrInvalidRequest
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	child, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.ctx, cancel)
	return child, func() { stop(); cancel() }, nil
}

// Database returns the exact database for related writes. Always use the
// handler's Work.Tx.Context() (or its derived context) for driver operations.
func Database(tx states.Tx) (*mongo.Database, error) {
	t, ok := tx.(*Transaction)
	if !ok || t == nil {
		return nil, states.ErrUnsupportedCapability
	}
	if err := t.check(); err != nil {
		return nil, err
	}
	return t.store.db, nil
}

func classify(err error) error {
	if err == nil {
		return nil
	}
	var server mongo.ServerError
	if errors.As(err, &server) && server.HasErrorLabel("TransientTransactionError") {
		return &states.Error{Kind: states.ErrTransactionDoomed, Op: "MongoDB transaction", Cause: err}
	}
	return err
}

func (t *Transaction) Load(ctx context.Context, b states.Binding, subject states.Subject, _ bool) (states.Record, error) {
	op, cancel, err := t.op(ctx)
	if err != nil {
		return states.Record{}, err
	}
	defer cancel()
	filter, err := t.store.filter(b, subject)
	if err != nil {
		return states.Record{}, err
	}
	projection := bson.D{{Key: "_id", Value: 1}, {Key: b.StateColumn, Value: 1}, {Key: b.VersionColumn, Value: 1}}
	for _, name := range append([]string{b.TenantColumn, b.DeletedAtColumn}, b.DataColumns...) {
		if name != "" {
			projection = append(projection, bson.E{Key: name, Value: 1})
		}
	}
	var doc bson.M
	err = t.store.db.Collection(b.Table).FindOne(op, filter, options.FindOne().SetProjection(projection)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return states.Record{}, states.ErrNotFound
	}
	if err != nil {
		return states.Record{}, classify(err)
	}
	// Mongo equality also matches array elements. Do not authorize a malformed
	// multi-valued tenant or soft-delete field merely because the query matched.
	if b.TenantColumn != "" {
		tenant, ok := doc[b.TenantColumn].(string)
		if !ok || tenant != subject.TenantID {
			return states.Record{}, states.ErrNotFound
		}
	}
	if b.DeletedAtColumn != "" && doc[b.DeletedAtColumn] != nil {
		return states.Record{}, states.ErrNotFound
	}
	state, ok := doc[b.StateColumn].(string)
	if !ok || state == "" {
		return states.Record{}, states.ErrUnknownState
	}
	var version int64
	switch v := doc[b.VersionColumn].(type) {
	case int64:
		version = v
	case int32:
		version = int64(v)
	default:
		return states.Record{}, states.ErrInvalidRequest
	}
	if version < 0 {
		return states.Record{}, states.ErrInvalidRequest
	}
	data := make(map[string]any, len(b.DataColumns))
	for _, field := range b.DataColumns {
		data[field] = doc[field]
	}
	t.loaded[scopeID(b, subject)] = b.Clone()
	return states.Record{State: state, Version: version, Data: data}, nil
}

func (t *Transaction) CompareAndSwap(ctx context.Context, b states.Binding, subject states.Subject, previous states.Record, next string, changes states.Changes) error {
	op, cancel, err := t.op(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	filter, err := t.store.filter(b, subject)
	if err != nil {
		return err
	}
	if err := b.ValidateChanges(changes); err != nil {
		return err
	}
	if _, ok := t.loaded[scopeID(b, subject)]; !ok || previous.Version < 0 || previous.Version == math.MaxInt64 || next == "" {
		return states.ErrInvalidRequest
	}
	filter = append(filter, bson.E{Key: b.StateColumn, Value: previous.State}, bson.E{Key: b.VersionColumn, Value: previous.Version})
	set := bson.D{{Key: b.StateColumn, Value: next}, {Key: b.VersionColumn, Value: previous.Version + 1}}
	for field, value := range changes {
		set = append(set, bson.E{Key: field, Value: value})
	}
	result, err := t.store.db.Collection(b.Table).UpdateOne(op, filter, bson.D{{Key: "$set", Value: set}})
	if err != nil {
		return classify(err)
	}
	if result.MatchedCount != 1 {
		return states.ErrVersionConflict
	}
	return nil
}

// MongoDB has no savepoints. Reject before invoking a callback, rather than
// pretending a nested unit of work can be rolled back independently.
func (t *Transaction) Atomic(context.Context, func(states.Tx) error) error {
	if err := t.check(); err != nil {
		return err
	}
	return states.ErrUnsupportedCapability
}

func (t *Transaction) AfterCommit(fn func(context.Context) error) error {
	if err := t.check(); err != nil {
		return err
	}
	if fn == nil {
		return states.ErrInvalidRequest
	}
	t.callbacks = append(t.callbacks, fn)
	return nil
}

func (t *Transaction) finishSession() {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.original), 5*time.Second)
	defer cancel()
	t.session.EndSession(cleanup)
}

func (t *Transaction) Commit(ctx context.Context) error {
	if t.closed {
		return states.ErrTransactionClosed
	}
	if err := t.check(); err != nil {
		_ = t.Rollback(ctx)
		return err
	}
	if err := ctx.Err(); err != nil {
		_ = t.Rollback(ctx)
		return err
	}
	t.closed = true
	op, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.ctx, cancel)
	err := t.session.CommitTransaction(mongo.NewSessionContext(op, t.session))
	stop()
	cancel()
	t.finishSession()
	callbacks := t.callbacks
	t.callbacks = nil
	if err != nil {
		// Conservatively treat an unsuccessful commit response as ambiguous;
		// recover the receipt before repeating any business operation.
		return &states.Error{Kind: states.ErrOutcomeUnknown, Op: "MongoDB commit", Cause: err}
	}
	var failures []error
	for _, fn := range callbacks {
		if err := runCallback(context.WithoutCancel(t.original), fn); err != nil {
			failures = append(failures, err)
		}
	}
	if len(failures) > 0 {
		return &states.PostCommitError{Cause: errors.Join(failures...)}
	}
	return nil
}

func runCallback(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("mongostore: post-commit callback panicked")
		}
	}()
	return fn(ctx)
}

func (t *Transaction) Rollback(context.Context) error {
	if t.closed {
		return states.ErrTransactionClosed
	}
	t.closed = true
	t.callbacks = nil
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.original), 5*time.Second)
	defer cancel()
	err := t.session.AbortTransaction(mongo.NewSessionContext(cleanup, t.session))
	t.session.EndSession(cleanup)
	return err
}

var _ states.Store = (*Store)(nil)
var _ states.Transaction = (*Transaction)(nil)
