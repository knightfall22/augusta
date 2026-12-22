// Package keygen generates API keys of the form
//
//	tsk_<43-char base62 secret>_<6-char base62 CRC32 checksum>
//
// The plaintext key is returned to the caller exactly once. Only the Record
// (SHA-256 hash, display hint and metadata) is meant to be persisted.
package keygen

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/big"
	"strings"
	"time"
)

const (
	// Prefix identifies keys issued by this application.
	Prefix = "tsk_"

	secretBytes    = 32 // 256 bits of entropy
	secretLength   = 43 // base62 chars needed for 32 bytes (62^43 > 2^256)
	checksumLength = 6  // base62 chars needed for a uint32 (62^6 > 2^32)
	hintChars      = 4  // secret chars shown at each end of the hint

	// KeyLength is the total length of a generated key.
	KeyLength = len(Prefix) + secretLength + 1 + checksumLength
)

const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// Record is what you store. It never contains the plaintext key.
type Record struct {
	Name      string
	Hash      []byte     // SHA-256 of the full key; store in a UNIQUE indexed column
	Hint      string     // e.g. "tsk_4fQ9…kNv9"; for display only, never for lookup
	CreatedAt time.Time  // UTC
	ExpiresAt *time.Time // nil means the key never expires
}

// Generate creates a new key. A ttl of 0 means the key never expires.
//
// Return the key to the caller once and persist only rec. Do not log the key.
func Generate(name string, ttl time.Duration) (key string, rec Record, err error) {
	if strings.TrimSpace(name) == "" {
		return "", Record{}, errors.New("keygen: name is required")
	}
	if ttl < 0 {
		return "", Record{}, errors.New("keygen: ttl must not be negative")
	}

	raw := make([]byte, secretBytes)
	if _, err := rand.Read(raw); err != nil { // crypto/rand: OS CSPRNG
		return "", Record{}, fmt.Errorf("keygen: reading random bytes: %w", err)
	}

	secret := encodeBase62(raw, secretLength)
	body := Prefix + secret
	key = body + "_" + checksum(body)

	now := time.Now().UTC()
	rec = Record{
		Name:      name,
		Hash:      HashKey(key),
		Hint:      Prefix + secret[:hintChars] + "…" + secret[len(secret)-hintChars:],
		CreatedAt: now,
	}
	if ttl > 0 {
		exp := now.Add(ttl)
		rec.ExpiresAt = &exp
	}
	return key, rec, nil
}

// HashKey returns the SHA-256 hash of a key. Use it in your verification code
// so lookups hash keys exactly the way Generate does.
func HashKey(key string) []byte {
	sum := sha256.Sum256([]byte(key))
	return sum[:]
}

// ValidFormat reports whether key has the right prefix, length, alphabet and
// checksum. It catches typos and garbage before a database lookup; it is not
// a security check.
func ValidFormat(key string) bool {
	if len(key) != KeyLength || !strings.HasPrefix(key, Prefix) {
		return false
	}
	sep := len(Prefix) + secretLength
	if key[sep] != '_' {
		return false
	}
	body, sum := key[:sep], key[sep+1:]
	for i := len(Prefix); i < len(body); i++ {
		if strings.IndexByte(alphabet, body[i]) < 0 {
			return false
		}
	}
	return sum == checksum(body)
}

// checksum returns the CRC32 of body as a fixed-width base62 string.
func checksum(body string) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], crc32.ChecksumIEEE([]byte(body)))
	return encodeBase62(b[:], checksumLength)
}

// encodeBase62 encodes data as a big-endian number in base62, left-padded
// with '0' to exactly width characters.
func encodeBase62(data []byte, width int) string {
	n := new(big.Int).SetBytes(data)
	base := big.NewInt(62)
	mod := new(big.Int)
	out := make([]byte, width)
	for i := width - 1; i >= 0; i-- {
		n.DivMod(n, base, mod)
		out[i] = alphabet[mod.Int64()]
	}
	return string(out)
}
