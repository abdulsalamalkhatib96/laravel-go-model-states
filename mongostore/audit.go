package mongostore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func validKey(s string, max int) bool {
	return s != "" && len(s) <= max && utf8.ValidString(s)
}

type payloadDoc struct {
	ID      string `bson:"_id"`
	Payload string `bson:"payload"`
}

func (t *Transaction) FindReceipt(ctx context.Context, b states.Binding, subject states.Subject, key string) (states.Receipt, bool, error) {
	var receipt states.Receipt
	if !validKey(key, 200) {
		return receipt, false, states.ErrInvalidRequest
	}
	if _, err := t.Load(ctx, b, subject, false); err != nil {
		return receipt, false, err
	}
	op, cancel, err := t.op(ctx)
	if err != nil {
		return receipt, false, err
	}
	defer cancel()
	var doc payloadDoc
	scope := scopeID(b, subject)
	err = t.store.db.Collection(t.store.cfg.ReceiptCollection).FindOne(op, bson.D{{Key: "_id", Value: hash(scope, key)}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return receipt, false, nil
	}
	if err != nil {
		return receipt, false, classify(err)
	}
	if json.Unmarshal([]byte(doc.Payload), &receipt) != nil || receipt.Key != key || !matchResult(receipt.Result, b, subject) {
		return states.Receipt{}, false, states.ErrIdempotencyConflict
	}
	receipt.Result.Status = states.Committed
	return receipt, true, nil
}

func (t *Transaction) SaveReceipt(ctx context.Context, b states.Binding, subject states.Subject, receipt states.Receipt) error {
	if !validKey(receipt.Key, 200) || receipt.Fingerprint == "" || !matchResult(receipt.Result, b, subject) {
		return states.ErrInvalidRequest
	}
	if _, err := t.Load(ctx, b, subject, false); err != nil {
		return err
	}
	op, cancel, err := t.op(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	receipt.Result.Status = states.Committed
	receipt.Result.Replayed = false
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	scope := scopeID(b, subject)
	_, err = t.store.db.Collection(t.store.cfg.ReceiptCollection).InsertOne(op, bson.D{
		{Key: "_id", Value: hash(scope, receipt.Key)},
		{Key: "scope", Value: scope},
		{Key: "payload", Value: string(raw)},
	})
	if mongo.IsDuplicateKeyError(err) {
		return &states.Error{Kind: states.ErrIdempotencyConflict, Op: "MongoDB receipt", Cause: err}
	}
	return classify(err)
}

func (t *Transaction) validateResult(result states.Result) error {
	b, ok := t.loaded[resultScope(result)]
	if !ok || !matchResult(result, b, result.Subject) || !validKey(result.TransitionID, 128) || result.NewVersion <= result.PreviousVersion {
		return states.ErrInvalidRequest
	}
	return nil
}

func (t *Transaction) AppendHistory(ctx context.Context, entry states.HistoryEntry) error {
	op, cancel, err := t.op(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	if err := t.validateResult(entry.Result); err != nil {
		return err
	}
	entry.Result.Status = states.Committed
	entry.Result.Replayed = false
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	r := entry.Result
	_, err = t.store.db.Collection(t.store.cfg.HistoryCollection).InsertOne(op, bson.D{
		{Key: "_id", Value: r.TransitionID},
		{Key: "scope", Value: resultScope(r)},
		{Key: "version", Value: r.NewVersion},
		{Key: "payload", Value: string(raw)},
	})
	return classify(err)
}

func (t *Transaction) History(ctx context.Context, b states.Binding, subject states.Subject, q states.HistoryQuery) ([]states.HistoryEntry, error) {
	if q.Limit == 0 {
		q.Limit = 50
	}
	if q.Limit < 1 || q.Limit > 100 || q.BeforeVersion < 0 {
		return nil, states.ErrInvalidRequest
	}
	if _, err := t.Load(ctx, b, subject, false); err != nil {
		return nil, err
	}
	op, cancel, err := t.op(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	filter := bson.D{{Key: "scope", Value: scopeID(b, subject)}}
	if q.BeforeVersion > 0 {
		filter = append(filter, bson.E{Key: "version", Value: bson.D{{Key: "$lt", Value: q.BeforeVersion}}})
	}
	cursor, err := t.store.db.Collection(t.store.cfg.HistoryCollection).Find(op, filter, options.Find().SetSort(bson.D{{Key: "version", Value: -1}}).SetLimit(int64(q.Limit)))
	if err != nil {
		return nil, classify(err)
	}
	defer closeCursor(op, cursor)
	entries := make([]states.HistoryEntry, 0)
	for cursor.Next(op) {
		var doc payloadDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		var entry states.HistoryEntry
		if json.Unmarshal([]byte(doc.Payload), &entry) != nil || doc.ID != entry.Result.TransitionID || !matchResult(entry.Result, b, subject) {
			return nil, fmt.Errorf("%w: history scope mismatch", states.ErrInvalidRequest)
		}
		entry.Result.Status = states.Committed
		entries = append(entries, entry)
	}
	if err := cursor.Err(); err != nil {
		return nil, classify(err)
	}
	return entries, nil
}

func closeCursor(ctx context.Context, cursor *mongo.Cursor) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = cursor.Close(cleanup)
}
