package log

import (
	"bytes"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
)

// TestEncryptionRoundTrip verifies that an encrypted log round-trips records
// across reopen and that on-disk bytes do not contain plaintext payloads.
// (ADR-021 acceptance: offline exposure reveals ciphertext only.)
func TestEncryptionRoundTrip(t *testing.T) {
	dir := t.TempDir()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	l, err := Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	want := []struct{ k, v []byte }{{[]byte("k1"), []byte("secret-value-1")}, {[]byte("k2"), []byte("secret-value-2")}}
	for _, r := range want {
		l.Append(r.k, r.v)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// On-disk segment must not contain the plaintext value.
	raw, err := os.ReadFile(filepath.Join(dir, segmentFileName(0)))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range want {
		if bytes.Contains(raw, r.v) {
			t.Fatalf("plaintext value %q found in encrypted segment", r.v)
		}
	}

	l2, err := Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = l2.Close() }()
	got, err := l2.Fetch(0, 10)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(got) != 2 || string(got[0].Value) != "secret-value-1" || string(got[1].Value) != "secret-value-2" {
		t.Fatalf("got %#v", got)
	}
}

// TestEncryptionWrongKeyFailsClosed: wrong key must not return records or
// silently truncate; it must fail on open/recovery.
func TestEncryptionWrongKeyFailsClosed(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{1}, 32)
	l, err := Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err != nil {
		t.Fatal(err)
	}
	l.Append([]byte("k"), []byte("v"))
	_ = l.Close()

	bad := bytes.Repeat([]byte{2}, 32)
	_, err = Open(dir, WithEncryptionKey(bad), WithSyncOnAppend(false))
	if err == nil {
		t.Fatal("expected error opening encrypted log with wrong key")
	}
}

// TestEncryptionMissingKeyFailsClosed: encrypted marker without key must fail.
func TestEncryptionMissingKeyFailsClosed(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{3}, 32)
	l, err := Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err != nil {
		t.Fatal(err)
	}
	l.Append([]byte("k"), []byte("v"))
	_ = l.Close()

	_, err = Open(dir, WithSyncOnAppend(false))
	if err == nil {
		t.Fatal("expected error opening encrypted log without key")
	}
}

// TestEncryptionPlaintextMismatchFailsClosed: existing plaintext log must not
// be silently reinterpreted under an encryption key.
func TestEncryptionPlaintextMismatchFailsClosed(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, WithSyncOnAppend(false))
	if err != nil {
		t.Fatal(err)
	}
	l.Append([]byte("k"), []byte("v"))
	_ = l.Close()

	key := bytes.Repeat([]byte{4}, 32)
	_, err = Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err == nil {
		t.Fatal("expected error opening plaintext log with encryption key")
	}
}

// TestEncryptionTamperFailsClosed: a flipped bit in ciphertext must be detected
// (GCM auth) and must not surface as a torn-tail truncation.
func TestEncryptionTamperFailsClosed(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{5}, 32)
	l, err := Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err != nil {
		t.Fatal(err)
	}
	l.Append([]byte("k"), []byte("v"))
	_ = l.Close()

	seg := filepath.Join(dir, segmentFileName(0))
	raw, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < 20 {
		t.Fatal("segment too small")
	}
	raw[len(raw)-1] ^= 0x01
	if err := os.WriteFile(seg, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err == nil {
		t.Fatal("expected auth error on tampered encrypted segment")
	}
}

// TestEncryptionReadRangeReturnsPlaintext: replication ReadRange must return
// plaintext frames (mesh is the transit confidentiality boundary; receivers
// re-encrypt at rest with their own key).
func TestEncryptionReadRangeReturnsPlaintext(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{6}, 32)
	l, err := Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	l.Append([]byte("k"), []byte("plaintext-value"))
	raw, err := l.ReadRange(0, 0)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	if !bytes.Contains(raw, []byte("plaintext-value")) {
		t.Fatalf("ReadRange should return plaintext frames for replication; got %q", raw)
	}
}

// TestEncryptionCompactRoundTrip: compaction must preserve last-per-key
// semantics and produce a readable encrypted log.
func TestEncryptionCompactRoundTrip(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{7}, 32)
	l, err := Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err != nil {
		t.Fatal(err)
	}
	l.Append([]byte("k"), []byte("v1"))
	l.Append([]byte("k"), []byte("v2"))
	l.Append([]byte("k2"), []byte("v3"))
	if err := l.Compact(); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := Open(dir, WithEncryptionKey(key), WithSyncOnAppend(false))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = l2.Close() }()
	got, err := l2.Fetch(0, 10)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	// Compaction keeps last per key; offset numbering may be renumbered by
	// compaction implementation - just verify values present.
	vals := map[string]bool{}
	for _, r := range got {
		vals[string(r.Value)] = true
	}
	if !vals["v2"] || !vals["v3"] {
		t.Fatalf("expected v2,v3 after compaction, got %+v", got)
	}
}
