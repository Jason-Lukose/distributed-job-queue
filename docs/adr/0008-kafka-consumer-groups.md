# 8. Deliver through a Kafka consumer group

**Status:** accepted, 2026-12-24

## Context
Many workers must share the waiting jobs, and a crashed worker's messages must reach another.

## Options
1. Workers poll PostgreSQL, as in Milestone 1.
2. A Kafka consumer group: each partition belongs to one worker.
3. A Kafka share group: messages are handed out one at a time.

## Decision
Option 2, with 12 partitions and no message key.

- **A worker commits an offset only after the claim is saved in PostgreSQL.** If it dies first, another worker receives the message again. If PostgreSQL is down, it waits.
- **It takes messages only for its free slots**, so jobs it cannot start stay visible as lag.
- **PostgreSQL can replace a lost message.** The scheduler announces a job again if nobody claims it within a minute, doubling the wait each time up to 16 minutes.
- **Running programs survive losing Kafka's data.** The publisher recreates the topic, and workers join the new one.

Option 1 is simpler and would serve this scale, but every worker adds polling load to the database that also stores the results. Option 3 suits job queues better, because it avoids the first downside below. It is newer, and offsets and partitions are what this project's requirements ask for.

## Downside accepted
- A job can wait behind a busy worker that owns its partition while another worker is idle.
- At most 12 workers receive messages.
- After a crash, that worker's partitions wait up to 10 s for a new owner.
- Offsets are committed at claim time, so lag does not include running jobs. Milestone 3 must scale on both.
