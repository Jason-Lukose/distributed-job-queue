# 7. Announce jobs through a transactional outbox

**Status:** accepted, 2026-12-24

## Context
Accepting a job means two writes: the job in PostgreSQL and a message in Kafka. No transaction covers both, so a crash between them could leave a stored job that no worker hears about, or a message for a job that does not exist.

## Options
1. Write to PostgreSQL, then send to Kafka from the API.
2. Write the job and an `outbox` row in one transaction; a separate publisher sends the rows.
3. Read PostgreSQL's change log with a tool such as Debezium.

## Decision
Option 2. The publisher locks a batch of rows, sends them, and deletes them only once Kafka has confirmed. A crash before the delete commits sends them again. Several publishers share the work with `SKIP LOCKED`.

The message is only a hint that carries a job ID. The claim in PostgreSQL decides whether the job runs, so repeats and late messages are harmless.

Option 1 can lose a job. Option 3 avoids polling but adds a system to run.

## Downside accepted
The publisher polls every 100 ms, which adds delay and constant light load. Messages can be repeated. A long Kafka outage grows the outbox, though submissions keep working. A batch succeeds or fails as a whole, so with several brokers one failing partition would hold up the rest; sending must then report each message separately.
