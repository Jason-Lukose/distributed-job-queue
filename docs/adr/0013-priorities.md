# 13. Priorities share the workers

**Status:** accepted, 2026-12-25

## Context
Urgent jobs should start sooner, but low ones must still run while urgent work keeps arriving. Kafka delivers each partition in order, so one topic cannot let a job pass another.

## Options
1. Strict order: high first, always.
2. One topic for each priority, with workers dividing their turns between them.
3. Raise a job's priority the longer it waits.

## Decision
Option 2. When all three topics have jobs waiting, turns go 6 to high, 3 to normal, and 1 to low, spread out rather than in blocks. A topic with nothing to give passes its turn on and cannot save turns up.

Each worker has one consumer group for each topic, so a backlog in one cannot delay the others. Normal kept the old topic name, so old and new versions can run together during an upgrade.

Option 1 would starve low jobs. Option 3 needs an order that changes over time, which Kafka cannot keep.

## Downside accepted
- High is favoured, not first. It gets 6 turns in 10, and a running job is never interrupted.
- Shares count jobs, not time. Long low jobs use more than a tenth of the workers.
- Three groups instead of one means more connections to Kafka.
- If one topic cannot be written, the publisher stops for all three until it can.
