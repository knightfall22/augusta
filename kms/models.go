package kms

import (
	"errors"
	"time"
)

type KeyStatus string

var ERRKeyNotFound = errors.New("record not found")

var (
	Revoked KeyStatus = "revoked"
	Expired KeyStatus = "expired"
	Active  KeyStatus = "active"
)

// Record is what you store. It never contains the plaintext key.
type Record struct {
	Id               string     `bson:"_id" `
	Name             string     `bson:"name" json:"name"`
	Hash             []byte     `bson:"hash" json:"hash"` // SHA-256 of the full key; store in a UNIQUE indexed column
	Hint             string     `bson:"hint" json:"hint"` // e.g. "tsk_4fQ9…kNv9"; for display only, never for lookup
	Status           KeyStatus  `bson:"status" json:"status"`
	RevokedAt        *time.Time `bson:"revoked_at" json:"revoked_at"`
	RevokationReason string     `bson:"revokation_reason" json:"revokation_reason"`
	CreatedAt        time.Time  `bson:"created_at" json:"created_at"` // UTC
	ExpiresAt        time.Time  `bson:"expires_at" json:"expires_at"` // nil means the key never expires
}

type CreateRecord struct {
	Name      string    `bson:"name"`
	Hash      []byte    `bson:"hash"`
	Hint      string    `bson:"hint"`
	ExpiresAt time.Time `bson:"expires_at"`
}

type PostRecord struct {
	Name       string `json:"name" validate:"required"`
	TTLSeconds int    `json:"ttl_seconds" validate:"required,gt=0"`
}

type RevokeKey struct {
	Reason string `json:"reason" validate:"required"`
}

type PostReturnRecord struct {
	Name      string    `bson:"name"`
	Hash      []byte    `bson:"hash"`
	Key       string    `bson:"key"`
	Hint      string    `bson:"hint"`
	ExpiresAt time.Time `bson:"expires_at"`
}

type PaginatedList[T any] struct {
	Data        []T `json:"data"`
	Limit       int
	CurrentPage int
	HasNextPage bool  `json:"has_next_page"`
	TotalCount  int64 `json:"total_count"`
}

type APIResponse struct {
	Status  string `json:"status"`
	Error   bool   `json:"error"`
	Message string `json:"message"`
	Data    any    `json:"data"`
}
