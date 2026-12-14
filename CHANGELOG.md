# Changelog

Every push to `main` publishes a new patch version automatically (see `version.json` — height-based,
not manually tagged), so not every version number gets its own entry here. This file tracks what
actually changed.

## Unreleased

- Pipe model: `redis` source (consumer groups, pending recovery, dead-replica claim) → optional type filter →
  passthrough → `http` destination. At-least-once with `Idempotency-Key`, `traceparent` propagation.
- `eventhubs` source (processor + blob checkpoints, checkpoint after delivery) and destination; `redis` destination.
- `objectstore` destination (`azure-blob`, `file`): templated names, create-only writes so redelivery is idempotent.
- Template map (`Map.Template`) via rule-engine-service v2, with `OnNoMatch` skip/fail; missing template = unhealthy pipe.
- Redis source: `Partitions` (`{partition}` in the stream key), `HeaderFields` mapping for compact field names, raw-byte bodies preserved end to end; objectstore `{entryId}` token.
- objectstore shared-key access with `ServiceUri`: credentials from `AccountName`/`AccountKey` or from a `ConnectionString`.
- Redis source: optional `Source.ConnectionString` per pipe, overriding `Host:RedisConnectionString`; the consumer group lives on that Redis.
  **Behaviour change:** earlier versions silently ignored this setting on a `redis` source. If a pipe already has it, remove it before upgrading to keep reading from `Host:RedisConnectionString`; otherwise the pipe switches to that Redis, and an invalid value stops the host at startup.
- `Concurrency`: opt-in parallel delivery within a batch (unordered).
- Fix: an unreachable Redis no longer delays startup. The host and the pipes on other Redises start at once; the pipes that need it wait and carry on when it is back.
- Fix: a delivery that failed just as the host was stopping logged a source error and marked the pipe Faulted; it is now treated as a normal shutdown. The message was, and is, left unacked and redelivered.
- Failure policies `block` and `skip-and-alert`, exponential-backoff retry.
- Startup validation and `--validate` dry run; per-pipe health (`/health`, `/health/live`) and OTLP metrics.
