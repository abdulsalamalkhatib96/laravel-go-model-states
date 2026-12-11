package mongostore

import (
	"context"
	"encoding/json"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// OutboxSink persists events on the same transaction and database.
type OutboxSink struct{ Store *Store }

func (s OutboxSink) AppendEvent(ctx context.Context, tx states.Tx, event states.Event) error {
	t, ok := tx.(*Transaction)
	if !ok || t == nil || t.store != s.Store || s.Store == nil {
		return states.ErrUnsupportedCapability
	}
	op, cancel, err := t.op(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	if !validKey(event.ID, 191) || t.validateResult(event.Entry.Result) != nil {
		return states.ErrInvalidRequest
	}
	event.Entry.Result.Status = states.Committed
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = t.store.db.Collection(t.store.cfg.OutboxCollection).InsertOne(op, bson.D{
		{Key: "_id", Value: event.ID},
		{Key: "scope", Value: resultScope(event.Entry.Result)},
		{Key: "occurred_at", Value: event.Entry.Result.OccurredAt},
		{Key: "published_at", Value: nil},
		{Key: "payload", Value: string(raw)},
	})
	return classify(err)
}

func (s *Store) PendingEvents(ctx context.Context, limit int) ([]states.Event, error) {
	if limit < 1 || limit > 1000 || mongo.SessionFromContext(ctx) != nil {
		return nil, states.ErrInvalidRequest
	}
	collection := s.db.Collection(s.cfg.OutboxCollection, options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()))
	cursor, err := collection.Find(ctx, bson.D{{Key: "published_at", Value: nil}}, options.Find().SetSort(bson.D{{Key: "occurred_at", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	defer closeCursor(ctx, cursor)
	events := make([]states.Event, 0)
	for cursor.Next(ctx) {
		var doc payloadDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		var event states.Event
		if json.Unmarshal([]byte(doc.Payload), &event) != nil || event.ID != doc.ID {
			return nil, states.ErrInvalidRequest
		}
		events = append(events, event)
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	return events, nil
}

// MarkPublished is called only after destination acknowledgement. It is
// idempotent; multiple workers may publish the same event.
func (s *Store) MarkPublished(ctx context.Context, id string) error {
	if !validKey(id, 191) || mongo.SessionFromContext(ctx) != nil {
		return states.ErrInvalidRequest
	}
	_, err := s.db.Collection(s.cfg.OutboxCollection, options.Collection().SetWriteConcern(writeconcern.Majority())).UpdateOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "published_at", Value: nil}}, bson.D{{Key: "$set", Value: bson.D{{Key: "published_at", Value: time.Now().UTC()}}}})
	return err
}

func (s *Store) PublishPending(ctx context.Context, limit int, publish func(context.Context, states.Event) error) (int, error) {
	if publish == nil {
		return 0, states.ErrInvalidRequest
	}
	events, err := s.PendingEvents(ctx, limit)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return count, err
		}
		if err := publish(ctx, event); err != nil {
			return count, err
		}
		if err := s.MarkPublished(ctx, event.ID); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

var _ states.TransactionalEventSink = OutboxSink{}
