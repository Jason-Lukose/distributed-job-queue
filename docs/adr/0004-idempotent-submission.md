# 4. Idempotent submission

**Status:** accepted, 2026-12-24

## Context
If the connection drops after a commit, the client cannot know whether its job was stored. Retrying must not create a second job.

## Options
1. Look for the key, then insert.
2. A unique index on tenant and key, with `ON CONFLICT DO NOTHING`.
3. A separate table of keys that expire.

## Decision
Option 2. The database settles races; option 1 lets two simultaneous requests both find nothing. A SHA-256 of type and payload detects a key reused for different work, which is an error.

Only type and payload are compared. A client computing "run in 5 minutes" sends a different time on each try, and that is not a conflict.

## Downside accepted
A retry that changes only priority, attempts, timeout, or run time gets the original job with no warning. Keys never expire, so the index grows with the table.
