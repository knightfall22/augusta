package store

import (
	"context"
	"log"
	"time"

	"github.com/google/uuid"

	"github.com/knightfall22/augusta/kms"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type MongoStore struct {
	db   *mongo.Database
	keys *mongo.Collection
}

func NewMongoStore(DBName, uri string) (*MongoStore, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clientOptions := options.Client().ApplyURI(uri)
	client, err := mongo.Connect(clientOptions)
	if err != nil {
		log.Fatalf("An error has occured: %v\n", err)
	}

	err = client.Ping(ctx, nil)
	if err != nil {
		log.Fatalf("An error has occured: %v\n", err)
	}

	db := client.Database(DBName)

	indexkeysModel := []mongo.IndexModel{
		{
			Keys: bson.D{
				bson.E{Key: "hint", Value: 1},
			},
		},
		{
			Keys: bson.D{
				bson.E{Key: "hash", Value: 1},
			},
			Options: options.Index().SetUnique(true),
		},
	}

	_, err = db.Collection("keys").Indexes().CreateMany(ctx, indexkeysModel)
	if err != nil {
		log.Fatalf("An error has occured: %v\n", err)
	}

	return &MongoStore{
		db:   db,
		keys: db.Collection("keys"),
	}, nil
}

func (m *MongoStore) Create(ctx context.Context, record kms.CreateRecord) error {
	_, err := m.keys.InsertOne(ctx, map[string]any{
		"_id":        uuid.New().String(),
		"name":       record.Name,
		"hash":       record.Hash,
		"hint":       record.Hint,
		"expires_at": record.ExpiresAt,
		"created_at": time.Now(),
		"updatedAt":  time.Now(),
		"status":     kms.Active,
	})
	return err
}

func (m *MongoStore) Revoke(ctx context.Context, id string, reason string) error {
	return m.revokeKey(ctx, id, reason, kms.Revoked)
}

func (m *MongoStore) GetKey(ctx context.Context, id string) (*kms.Record, error) {
	var record kms.Record
	err := m.keys.FindOne(ctx, bson.M{"_id": id}).Decode(&record)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, kms.ERRKeyNotFound
		}
		return nil, err
	}

	if record.ExpiresAt.Before(time.Now()) {
		if err := m.revokeKey(ctx, id, "expired", kms.Expired); err != nil {
			return nil, err
		}
	}
	return &record, nil
}

func (m *MongoStore) revokeKey(ctx context.Context, id string, reason string, status kms.KeyStatus) error {
	res, err := m.keys.UpdateByID(ctx, bson.M{
		"_id":    id,
		"status": bson.M{"$ne": kms.Expired},
	}, bson.M{
		"$set": bson.M{
			"revokation_reason": reason,
			"status":            status,
		},
		"$currentDate": bson.M{
			"updated_at": true,
			"revoked_at": true,
		},
	})
	if err != nil {
		return nil
	}

	if res.MatchedCount == 0 {
		return kms.ERRKeyNotFound
	}
	return nil
}

func (m *MongoStore) List(ctx context.Context, status kms.KeyStatus, page, limit int) (*kms.PaginatedList[kms.Record], error) {
	filter := bson.M{}
	if status != "" {
		filter["status"] = status
	}

	if page == 0 {
		page = 1
	}

	if limit <= 0 || limit >= 100 {
		limit = 30
	}

	offset := (page - 1) * limit

	opts := options.Find().SetSkip(int64(offset)).SetLimit(int64(limit))

	cur, err := m.keys.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}

	var results []kms.Record
	if err := cur.All(ctx, &results); err != nil {
		return nil, err
	}

	total, err := m.keys.CountDocuments(ctx, filter)
	if err != nil {
		return nil, err
	}

	return &kms.PaginatedList[kms.Record]{
		Data:        results,
		TotalCount:  total,
		CurrentPage: page,
		Limit:       limit,
		HasNextPage: int64(offset+limit) < total,
	}, nil
}

func (m *MongoStore) GetKeyByHash(ctx context.Context, hash []byte) (*kms.Record, error) {
	var record kms.Record
	err := m.keys.FindOne(ctx, bson.M{"hash": hash}).Decode(&record)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, kms.ERRKeyNotFound
		}
		return nil, err
	}

	if record.ExpiresAt.Before(time.Now()) {
		if err := m.revokeKey(ctx, record.Id, "expired", kms.Expired); err != nil {
			return nil, err
		}
	}
	return &record, nil
}
