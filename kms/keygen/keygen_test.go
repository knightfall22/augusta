package keygen

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestGenerate(t *testing.T) {
	key, rec, err := Generate("ci-pipeline", 90*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	if len(key) != KeyLength || !strings.HasPrefix(key, Prefix) {
		t.Fatalf("unexpected key shape: %q", key)
	}
	if !ValidFormat(key) {
		t.Fatalf("generated key fails ValidFormat: %q", key)
	}
	if !bytes.Equal(rec.Hash, HashKey(key)) {
		t.Fatal("record hash does not match HashKey(key)")
	}

	secret := key[len(Prefix) : len(Prefix)+secretLength]
	wantHint := Prefix + secret[:4] + "…" + secret[len(secret)-4:]
	if rec.Hint != wantHint {
		t.Fatalf("hint = %q, want %q", rec.Hint, wantHint)
	}
	if rec.ExpiresAt == nil || rec.ExpiresAt.Sub(rec.CreatedAt) != 90*24*time.Hour {
		t.Fatal("unexpected expiry")
	}
}

func TestNoExpiry(t *testing.T) {
	_, rec, err := Generate("backup-script", 0)
	if err != nil {
		t.Fatal(err)
	}
	if rec.ExpiresAt != nil {
		t.Fatal("ttl 0 should mean no expiry")
	}
}

func TestInvalidInput(t *testing.T) {
	if _, _, err := Generate("  ", 0); err == nil {
		t.Fatal("expected error for empty name")
	}
	if _, _, err := Generate("x", -time.Second); err == nil {
		t.Fatal("expected error for negative ttl")
	}
}

func TestValidFormatRejectsTypos(t *testing.T) {
	key, _, _ := Generate("x", 0)
	b := []byte(key)
	i := len(Prefix) + 10
	if b[i] == 'a' {
		b[i] = 'b'
	} else {
		b[i] = 'a'
	}
	for _, bad := range []string{string(b), key[:len(key)-1], "tsk_short", "", "xyz" + key[3:]} {
		if ValidFormat(bad) {
			t.Fatalf("ValidFormat accepted %q", bad)
		}
	}
}

func TestUnique(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 10000; i++ {
		key, _, err := Generate("x", 0)
		if err != nil {
			t.Fatal(err)
		}
		if seen[key] {
			t.Fatal("duplicate key")
		}
		seen[key] = true
	}
}
