# ADR-021: Encryption at rest (segment frames, opt-in)

Status: accepted · 2026-12-01 · Implements ADR-011 D-011 follow-through. Storage-adjacent; mandatory storage review required before merge.

## Context

ADR-011 D-011 explicitly deferred encryption at rest: "needs its own threat model (KMS vs local passphrase vs HSM; performance on the fsync path; key distribution for federation) and belongs in ADR-012." Operators run Firn on hosts where disk theft, snapshot leakage, backup exposure, or decommissioned-volume recovery are plausible threats. Plaintext segment files (`*.log`), internal topic logs (`__consumer_offsets`, `__queue_attempts`, `__audit`, `__api_keys`, `__federation_*`), and compaction temp files are in scope.

## Threat model

### In scope

- **Offline disk/snapshot/backup exposure**: attacker obtains segment files, compaction artifacts, or backups but does not have the running process's memory or the encryption key file.
- **Wrong-key / missing-key safety**: opening encrypted data without the correct key must fail closed; it must never silently truncate or return corrupt plaintext.
- **Tampering at rest**: modified ciphertext/frames must be detected on read (authentication failure) and fail closed.
- **Plaintext→encrypted migration footgun**: opening an existing plaintext log with an encryption key (or vice versa) must fail closed with an actionable error.

### Out of scope (this slice)

- **Compromised host / OS root / running process memory**: attacker can read the key file or process memory; encryption at rest does not help. (Same boundary as ADR-011.)
- **KMS/HSM key wrapping, key rotation, re-encryption**: operator supplies a 32-byte AES-256 key file. Rotation/migration is an operator procedure (drain, offline re-encrypt, restart) — not automated.
- **Encryption of topic metadata (`topics.json`) or quorum metadata**: this slice encrypts FileLog segment frames (partition logs + internal FileLogs owned by the broker). Metadata files are small and may be addressed in a follow-up; they must not contain record payloads.
- **FIPS-validated crypto module selection** beyond Go stdlib crypto; no cgo.
- **Traffic analysis / record-size hiding**: the on-disk length prefix reveals approximate frame size. Record contents, keys, values, timestamps, offsets-in-frame, and CRC are encrypted.
- **Replication transport secrecy**: already covered by mesh mTLS (ADR-011 D-003). Replication transfers plaintext frames over the mesh; each node encrypts at rest with its own key.

## Decision

1. **Algorithm**: AES-256-GCM per frame. Stdlib only (`crypto/aes`, `crypto/cipher`, `crypto/rand`). 12-byte random nonce per encrypted frame; GCM tag authenticates ciphertext.
2. **On-disk format (encrypted, opt-in)**: `[encLen u32][nonce 12][ciphertext]`, where `ciphertext = AES-256-GCM.Seal(nonce, plaintextFrame)` and `plaintextFrame` is the exact original frame `[len u32][crc u32][offset i64][ts i64][keyLen u32][valueLen u32][key][value]`. `encLen = 12 + len(plaintextFrame) + 16`. Plaintext mode is byte-identical to v0.4.0.
3. **Digest/content addressing**: block digests and content addresses are computed over **plaintext** frame bytes, not ciphertext. This keeps block IDs deterministic across replicas (which encrypt with different nonces/keys) and preserves ADR-007 content-addressing semantics.
4. **Replication**: `ReadRange` returns plaintext frames; `AppendReplicatedFrames` accepts plaintext frames and re-encrypts at rest on the receiving node. Mesh transport remains the confidentiality boundary in transit.
5. **Key management**: `-encryption-key-file=PATH` (firnd). File contains 64 hex chars (recommended) or 32 raw bytes. The operator is responsible for file permissions (0600) and secret storage. No key in flags/env values that leak via process listing; file path is the interface.
6. **Fail closed**: missing/wrong key, tampered frame (GCM auth failure), or marker/key mismatch causes Open/read to return an error. Recovery never truncates authenticated-encrypted data as a torn tail. An `encryption.json` marker in each log directory records that encryption is enabled; Open refuses plaintext-vs-encrypted mismatches.
7. **Scope**: all FileLog segment frames — user partition logs and broker-owned internal logs (`__consumer_offsets`, `__queue_attempts`, `__audit`, `__api_keys`, `__federation_peers`, `__federation_cursors`) — are encrypted when the broker is configured with a key. In-memory mode is unaffected.

## Consequences

- **Performance**: AES-GCM adds CPU per frame (encrypt on write, decrypt on read/recovery/compaction). Expected to be small relative to fsync on the durability path; measure before making stronger claims. No fsync semantics change.
- **No silent migration**: existing plaintext data cannot be opened with a key; operators must provision a fresh data dir or perform an explicit offline migration. Downgrading from encrypted to plaintext is equally refused.
- **Key loss = data loss**: if the key is lost, data is unrecoverable by design. Document prominently.
- **Compaction/recovery**: compaction reads/decrypts and rewrites/re-encrypts. Torn-tail recovery only truncates frames that fail to read as a complete payload (length-truncated); authentication failures are hard errors.
- **Backups**: backups contain ciphertext; restore requires the same key.

## Implementation notes (2026-12-01)

- `internal/log`: `WithEncryptionKey`, `frameCodec` (AES-256-GCM), `encryption.json` marker, encrypted read/write path, plaintext path byte-identical. `readFrameAt` returns plaintext + on-disk size; digest over plaintext.
- `internal/broker`: `WithEncryptionKey` wires key to partition logs and internal FileLogs.
- `cmd/firnd`: `-encryption-key-file` flag; hex or raw 32-byte key file.
- Tests: round-trip with encryption; wrong key fails closed; missing key with marker fails closed; plaintext log with key fails closed; tampered ciphertext fails closed; recovery/compaction/read-range work under encryption.

## Open items

- Key rotation / re-encryption tooling (`firn-cli` or offline tool).
- KMS/HSM envelope encryption (DEK wrapped by KEK) — separate ADR/slice.
- Encrypt `topics.json` and quorum metadata at rest.
- Optional record-size padding to reduce size leakage.
