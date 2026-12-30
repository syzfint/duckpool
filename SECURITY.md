# Security Policy

## Reporting a Vulnerability
Please report security issues privately via GitHub Security Advisories rather than opening a public issue.

## Cryptographic Provenance Key Hygiene
- Set `DUCKPOOL_MERKLE_KEY` via a secrets manager or environment variable in production.
- If unset, `MerkleProvenanceChain` automatically generates an ephemeral per-process 256-bit key via `secrets.token_hex(32)` so no hardcoded secret is ever used.
