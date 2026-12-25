# 11. The trace is stored with the job

**Status:** accepted, 2026-12-24

## Context
One trace should show a job from `SubmitJob` to its handler. The steps run in four processes. Between them a job may wait for hours, be retried, or be announced twice.

## Options
1. Pass the trace context in Kafka message headers.
2. Store it in the job's row.
3. Start a new trace for each attempt and link it to the first.

## Decision
Option 2. The API saves the W3C `traceparent` in the same transaction as the job. The publisher and the workers read it from PostgreSQL. Kafka messages still carry only a job ID, so they stay hints that can be lost or repeated without harm (ADR 1).

With option 1, a retry or a delayed job, which the scheduler announces, would have no trace unless the context were stored anyway.

Tracing is off unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set. A trace server that is down never delays a job: spans are sent in the background and dropped if they cannot be sent. Spans carry the job ID, attempt, and outcome. They never carry the payload or an error's text, which may quote it.

## Downside accepted
A job that retries for hours makes one long trace, and option 3 would be tidier for that. Every request is traced, which is fine here but would need sampling at high volume.
