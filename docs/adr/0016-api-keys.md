# 16. An API key for each caller, limited to one tenant

**Status:** accepted, 2026-12-25

## Context
Until now anyone who could reach the API could name any tenant and read, cancel, or replay its jobs. A tenant was only a label.

## Options
1. API keys: a random secret for each caller, checked against PostgreSQL.
2. Signed tokens (JWT) from a login service, checked without a database.
3. Client certificates.

## Decision
Option 1. It needs no other service, and one key can be ended without touching the rest.

- **A key works for one tenant.** One check, before any handler, turns the key into a tenant. Handlers use that tenant and never the one in the request. Naming another tenant is refused with `PERMISSION_DENIED`; another tenant's job ID gives `NOT_FOUND`, the same as an ID that does not exist.
- **PostgreSQL stores only a SHA-256 hash.** Slow password hashes protect secrets that people choose. A key is 256 random bits, which nobody can guess, so a fast hash is enough.
- **The API remembers a valid key for 30 seconds.** Otherwise every call would cost one more query.
- **Keys are made with a command that needs the database password** (`make key`). There is no API for it, so a stolen key cannot make more keys.

## Downside accepted
- A revoked key can work for up to 30 seconds more.
- Keys do not expire by themselves.
- A key can do everything for its tenant: there is no read-only kind.
- A wrong key costs one small query, because wrong keys are not remembered. At most four are looked up at once, so that a flood of them cannot take the connections that real callers need. During one, a new key waits its turn.
