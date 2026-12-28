# Changelog — waffle-commons/queue

All notable changes to this component are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Released in lockstep with the Waffle Commons umbrella tag.

## [Unreleased]

### Security
- S-B2-02 (LOW, queue).
- S-B3-05 (LOW, queue).
- S-B1-02 (MEDIUM, queue).
- S-B1-07 (LOW, queue).
- S-B1-08 (LOW, queue).
- S-B2-04 (MEDIUM, queue).
- S-B3-07 (LOW, queue).
- S-B3-02 (MEDIUM, queue).
- S-B2-07 (LOW, queue).
- M-api-async-03 (LOW, queue).
- S-B2-09 (LOW, queue).
- S-B1-06 (LOW, queue).
- S-B2-01 (MEDIUM, queue).
- S-B2-05 (LOW, queue).
- S-B1-03 (LOW, queue).
- S-B3-04 (LOW, queue).
- S-A03-04 (LOW, queue).
- Second audit, M-api-async-02 (LOW, queue).
- Second audit, M-api-async-03 (LOW, queue).
- Second audit, S-A03-01 (MEDIUM, skeleton).

### Added
- `EnvelopeCodec` takes an optional `signingKey`, which must pass the framework's key-material rule (`KeyMaterial::isStrong()` from `waffle-commons/utils`: at least 32 bytes of key material once hex or base64 is decoded, at least 10 distinct bytes, no repeated 8-byte sequence, no `changeme` placeholder; `openssl rand -hex 32` passes, 32 hex characters do not): envelopes are then signed (HMAC-SHA256) and an entry without a valid signature is set aside with the new `UnreadableReason::Tampered`. Without a key nothing changes.
- `QueueObservers` (an optional PSR-3 logger and metrics registry), the optional last parameter of `RedisStreamsQueue` and `RedisFailedMessageStore`: every entry set aside as unreadable is logged with its reason (never its payload), counted as `waffle_queue_unreadable_total{queue,reason}` and keeps its reason in the `:unreadable` stream; every dead letter `list()` skips is logged.
- `EnvelopeCodec::read()` returns the envelope or an `Envelope\Unreadable` with its `Enum\UnreadableReason`; `decode()` is unchanged. A payload that is not JSON reads as `malformed`; the `type` it reports is the class the entry names only when it is an ASCII class name of at most 255 characters.
- `StreamsHealthCheck`'s optional last parameter, `$timeoutSeconds` (0.5 s by default).
- Retention: `StreamOptions`' optional `$unreadableMaxLength` (10 000) caps each `:unreadable` stream; `RedisFailedMessageStore`'s optional `$retentionSeconds` (14 days) keeps each dead letter that long, every `store()` trimming the older ones.
- `EnvelopeCodec`'s optional `$maxPayloadBytes` and `$maxPayloadDepth` (1 MiB and 64, the serializer's defaults): a payload past them is refused at dispatch (`encodeForDispatch()`) with a `QueueException`; `encode()`, which a retry and a dead letter use, stays unbounded.

### Changed
- A `QueueException` for a Redis command that failed no longer has a previous exception: its message holds phpredis's. One for a connection that could not be leased still chains the pool's.
- `RedisStreamsConsumer` and `RedisStreamsQueue` return whether `acknowledge()` or `release()` settled the delivery: false when another worker had settled it already, which is still logged as a warning (D-117 to D-119).
- `RedisStreamsDispatcher::dispatch()` checks the queue name before it builds the envelope: an empty or non-portable name throws `InvalidQueueNameException`, a `QueueExceptionInterface`, instead of the envelope's plain `InvalidArgumentException` (D-124).
- Requires `waffle-commons/utils`, for the key-material rule the signing key follows: the one dependency besides contracts the perimeter permits.
- M-api-async-07: `RedisStreamsQueue` composes two internal halves, `RedisStreamsDispatcher` (with the telemetry pair) and `RedisStreamsConsumer` (with the set-aside in `UnreadableEntries`); its name, constructor and behaviour are unchanged.
- M-api-async-14: every Redis operation of the driver and the dead-letter store runs through one internal `RedisLease` (acquire, client check, transport mapping, release), instead of seven copies of that sequence.
- `acknowledge()` and `release()` do nothing, and log a warning, when the delivery was already settled by another worker (XACK settled nothing): a slow holder no longer re-queues a handled message or forks a delivery into two.
- A reclaim adds the stopped deliveries Redis counts in one step, capped at `EnvelopeCodec::MAX_ATTEMPTS`: a delivery counter set by hand (`XCLAIM … RETRYCOUNT`) can no longer keep a worker busy.
- The codec reads as `malformed` an entry whose `attempts` exceed `EnvelopeCodec::MAX_ATTEMPTS` (1 000 000) or whose `id` is not printable `[A-Za-z0-9._-]`, at most 64: an entry is untrusted, and such values would overflow or break a log line.
- An entry without an `envelope` field is set aside with its raw fields (reason `malformed`) and settled, on a read and on a reclaim, instead of staying pending.
- A reclaimed delivery counts every worker that stopped while holding it, from Redis's own delivery counter (`XPENDING`): a message that kills each worker now reaches the attempt limit instead of coming back for ever.
- `StreamOptions::QUEUE_NAME_PATTERN` is now the contracts' `QueueDispatcherInterface::QUEUE_NAME_PATTERN`; `failed` stays reserved by this driver.
- **Breaking:** a queue name keeps to letters, digits, `.`, `_` and `-`, at most 200 (`StreamOptions::QUEUE_NAME_PATTERN`), and `failed` is reserved (`RESERVED_QUEUE_NAMES`, the dead-letter store's hash); any other name is an `Exception\InvalidQueueNameException` (an `InvalidArgumentException` and a `QueueExceptionInterface`) from the Redis Streams driver. A beta7 queue named with a `:` (`mail:high`) must be renamed, and its stream drained first. The key layout is unchanged.
- An entry whose envelope names another queue than the stream it was read from is set aside as `malformed`, instead of being handed out and settled on the other queue's keys.
- `psr/log` `^3.0` is now required directly (it came through the contracts before).
- **Breaking:** requires PHP `^8.5.14` (was `^8.5`), the security release of December 2026.
- CI: TruffleHog v3.100.1 (pinned with its `version:` input), igor-php 0.11.0 (pinned for every step of the igor job), Composer 2.11.2 and the Codecov CLI v11.3.2, each a fixed release.
- Development dependencies: PHPUnit 12.5.45, psalm 6.21.4, igor-php `^0.11.0` and mago `^1.61`. `phpunit.xml` drops `cacheResult`, the PHPUnit 12.5 default.
- `composer igor` runs `scripts/igor-pinned.sh`: igor-php 0.11.0, the release pinned there, kept in `vendor/` after its first download.
- `composer mago` runs `scripts/mago-pinned.sh`: Mago 1.61.0, the release pinned there, checked against its SHA-256 before it runs, kept in `vendor/` after its first download.
- `igor.json`: `Psr\` is back among the safe namespaces, which igor's own defaults include.

### Fixed
- M-api-async-13 (LOW, S): `acknowledge()`, setting an entry aside and the dead-letter store's `remove()` each write their keys in one Lua script, as `release()` does: a worker that stops between two commands no longer leaves an acknowledged entry behind, a second set-aside copy, or an order entry without a record.
- M-api-async-05 (LOW, S): `EnvelopeCodec::milliseconds()` inverts `instant()` before the epoch too (it was 1000 ms low there).

## [0.1.0-beta7] — 2026-11

**Theme: first release — background jobs on Redis Streams (QUEUE-02).**

### Added
- Initial scaffold from `waffle-commons/component-template`: CI pipeline (Mago, Igor, PHPUnit,
  TruffleHog, SBOM, Psalm taint analysis), Dependabot, Mago zero-baseline configuration.
- **Redis Streams driver ([QUEUE-02]).** `RedisStreams\RedisStreamsQueue` implements the contracts'
  `QueueDispatcherInterface` and `QueueConsumerInterface`: one stream and one consumer group per queue, a sorted set
  for delayed messages, `XAUTOCLAIM` reclaim of the deliveries a crashed worker left pending (the crash counts as a
  failed attempt), and an atomic Lua `release()`. The dispatcher records the W3C trace context in the envelope.
  `RedisStreams\StreamOptions` holds the consumer name, key prefix, group, claim idle time and promotion batch.
- `RedisStreams\RedisFailedMessageStore` — the dead-letter store: the full envelope, the reason and the failure
  time of every message given up on, oldest first.
- `Envelope\EnvelopeCodec` — envelopes as JSON, messages through the contracts' `DtoSerializerInterface`; rebuilds
  only allow-listed message classes, through their constructors, never with `unserialize()`. An entry it cannot
  read is set aside on the queue's `:unreadable` stream.
- `Exception\QueueException` (implements `QueueExceptionInterface`) for transport failures and refused commands.
- Integration tests against a real Redis (`WAFFLE_TEST_REDIS_HOST`, default `waffle-redis`), including a worker
  crash in mid-message and the dead-letter store.

- `Health\StreamsHealthCheck` (OPS-01, RFC-023 §3.3) — the `/readyz` probe for the Redis Streams driver: one `XLEN` on the queue's own stream through a leased connection, so it exercises the driver's key and permissions in one read round trip and reports how many messages wait. Critical by default; failures are reported down with the reason, never thrown.
### Dependencies
- `ext-redis` and `psr/clock` are direct requirements.
