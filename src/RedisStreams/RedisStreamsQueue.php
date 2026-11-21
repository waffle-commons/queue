<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use DateTimeImmutable;
use InvalidArgumentException;
use JsonException;
use Psr\Clock\ClockInterface;
use Redis;
use RedisException;
use Waffle\Commons\Contracts\Data\Connection\RedisConnectionInterface;
use Waffle\Commons\Contracts\Data\Connection\RedisConnectionPoolInterface;
use Waffle\Commons\Contracts\Data\Exception\DatabaseExceptionInterface;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\MessageInterface;
use Waffle\Commons\Contracts\Queue\QueueConsumerInterface;
use Waffle\Commons\Contracts\Queue\QueueDispatcherInterface;
use Waffle\Commons\Contracts\Serializer\Exception\SerializerExceptionInterface;
use Waffle\Commons\Contracts\Telemetry\NullTextMapPropagator;
use Waffle\Commons\Contracts\Telemetry\NullTracer;
use Waffle\Commons\Contracts\Telemetry\TextMapPropagatorInterface;
use Waffle\Commons\Contracts\Telemetry\TracerInterface;
use Waffle\Commons\Queue\Envelope\Enum\UnreadableReason;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Envelope\Unreadable;
use Waffle\Commons\Queue\Exception\InvalidQueueNameException;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\QueueObservers;

use function array_key_exists;
use function bin2hex;
use function is_array;
use function max;
use function min;
use function random_bytes;
use function str_contains;

/**
 * The reference queue driver, on Redis Streams ([QUEUE-02]).
 *
 * Each queue is a stream read through one consumer group, so every message goes
 * to one worker, and a delivery stays pending until the worker settles it.
 * `receive()` first moves the delayed messages that are due into the stream,
 * then reclaims the oldest delivery a worker left unsettled for longer than the
 * claim idle time (`XAUTOCLAIM`) — a crashed worker loses no message, and the
 * crash counts as a failed attempt — and only then reads a new entry.
 * `release()` settles a failed delivery and queues the next attempt in one Lua
 * script, so a crash in between cannot drop the message.
 *
 * Messages are encoded by the {@see EnvelopeCodec} (the serializer's JSON, never
 * `serialize()`); an entry it cannot read is set aside in the queue's
 * `:unreadable` stream instead of blocking the queue, with the reason, and is
 * logged and counted through the optional {@see QueueObservers}. The dispatcher records the
 * current W3C trace context in the envelope.
 *
 * Connections come from the contracts' Redis pool, leased per operation and
 * always released. Stateless between calls: safe in a FrankenPHP worker and in
 * `queue:work`.
 */
final readonly class RedisStreamsQueue implements QueueDispatcherInterface, QueueConsumerInterface
{
    /**
     * Moves the due delayed messages into the stream, atomically.
     * KEYS: the delayed set, the stream. ARGV: now (ms), the batch size.
     */
    private const string PROMOTE = <<<'LUA'
        local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
        for _, envelope in ipairs(due) do
            redis.call('ZREM', KEYS[1], envelope)
            redis.call('XADD', KEYS[2], '*', 'envelope', envelope)
        end
        return #due
        LUA;

    /**
     * Settles a delivery and queues its next attempt, atomically; returns 0, queueing nothing, when the delivery
     * was already settled elsewhere.
     * KEYS: the stream, the delayed set. ARGV: group, entry id, envelope, available at (ms), now (ms).
     */
    private const string RELEASE = <<<'LUA'
        -- Already settled elsewhere (another worker reclaimed and settled it): queue nothing.
        if redis.call('XACK', KEYS[1], ARGV[1], ARGV[2]) == 0 then
            return 0
        end
        redis.call('XDEL', KEYS[1], ARGV[2])
        if tonumber(ARGV[4]) > tonumber(ARGV[5]) then
            redis.call('ZADD', KEYS[2], ARGV[4], ARGV[3])
        else
            redis.call('XADD', KEYS[1], '*', 'envelope', ARGV[3])
        end
        return 1
        LUA;

    /**
     * Settles a delivery and deletes its entry, atomically (M-api-async-13); returns 0, deleting nothing, when the
     * delivery was already settled elsewhere.
     * KEYS: the stream. ARGV: group, entry id.
     */
    private const string ACKNOWLEDGE = <<<'LUA'
        local acked = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
        if acked == 0 then
            return 0
        end
        redis.call('XDEL', KEYS[1], ARGV[2])
        return acked
        LUA;

    /**
     * Copies an entry to the capped `:unreadable` stream, then settles and deletes it, atomically (M-api-async-13).
     * KEYS: the stream, the unreadable stream. ARGV: group, entry id, max length, entry, reason, type, error.
     */
    private const string SET_ASIDE = <<<'LUA'
        redis.call('XADD', KEYS[2], 'MAXLEN', ARGV[3], '*',
            'entry', ARGV[4], 'from', ARGV[2], 'reason', ARGV[5], 'type', ARGV[6], 'error', ARGV[7])
        redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
        redis.call('XDEL', KEYS[1], ARGV[2])
        return 1
        LUA;

    public function __construct(
        private RedisConnectionPoolInterface $pool,
        private EnvelopeCodec $codec,
        private ClockInterface $clock,
        private StreamOptions $options,
        private TracerInterface $tracer = new NullTracer(),
        private TextMapPropagatorInterface $propagator = new NullTextMapPropagator(),
        private QueueObservers $observers = new QueueObservers(),
    ) {}

    /**
     * @throws QueueException           When the message cannot be encoded or Redis refuses it.
     * @throws InvalidArgumentException When `$queue` is empty or not a valid queue name ({@see InvalidQueueNameException}).
     * @throws \Random\RandomException  When the platform CSPRNG is unavailable.
     */
    #[\Override]
    public function dispatch(
        MessageInterface $message,
        string $queue = self::DEFAULT_QUEUE,
        ?DateTimeImmutable $availableAt = null,
    ): Envelope {
        $now = $this->clock->now();
        $envelope = new Envelope($this->newId(), $message, $queue, $availableAt ?? $now, 0, $this->traceContext());
        $json = $this->encode($envelope, forDispatch: true);

        $lease = $this->acquire();
        try {
            $redis = self::client($lease);
            $added = $envelope->availableAt > $now
                ? $redis->zAdd(
                    $this->options->delayed($queue),
                    EnvelopeCodec::milliseconds($envelope->availableAt),
                    $json,
                )
                : $redis->xAdd($this->options->stream($queue), '*', ['envelope' => $json]);
            if ($added === false) {
                throw QueueException::refused($redis);
            }
        } catch (RedisException $exception) {
            throw QueueException::transport($exception);
        } finally {
            $this->pool->release($lease);
        }

        return $envelope;
    }

    /**
     * @throws QueueException           When Redis cannot be read.
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    #[\Override]
    public function receive(string $queue, int $timeoutMs = 0): ?Envelope
    {
        $stream = $this->options->stream($queue);
        $lease = $this->acquire();
        try {
            $redis = self::client($lease);
            $now = $this->clock->now();
            $promoted =
                $redis->eval(
                    self::PROMOTE,
                    [
                        $this->options->delayed($queue),
                        $stream,
                        (string) EnvelopeCodec::milliseconds($now),
                        (string) $this->options->promoteBatch,
                    ],
                    2,
                ) !== false;
            if (!$promoted) {
                throw QueueException::refused($redis);
            }

            $reclaimed = new Reclaimer($this->options)->claim($redis, $stream);
            $entry = $reclaimed === null
                ? $this->read($redis, $stream, $timeoutMs)
                : [$reclaimed[0], $reclaimed[1], $reclaimed[2]];
            if ($entry === null) {
                return null;
            }

            // No envelope field: not a message at all. Set aside with its raw fields, like any unreadable entry,
            // so it never stays pending.
            if ($entry[1] === null) {
                $this->setAside($redis, $queue, $entry[0], $entry[2], new Unreadable(UnreadableReason::Malformed));

                return null;
            }

            $envelope = $this->codec->read($entry[1]);
            // An envelope that names another queue than the stream it was read from would be settled on
            // that other queue's keys: it is set aside instead, never handed out.
            if (!$envelope instanceof Unreadable && $envelope->queue !== $queue) {
                $envelope = new Unreadable(UnreadableReason::Malformed, $envelope->message::class);
            }

            if ($envelope instanceof Unreadable) {
                $this->setAside($redis, $queue, $entry[0], $entry[1], $envelope);

                return null;
            }

            if ($reclaimed === null) {
                return $envelope->withReceipt($entry[0]);
            }

            // A reclaimed delivery was left unsettled by a worker that stopped: each such stop counts as a
            // failed attempt. Redis counts the deliveries itself (XPENDING), so the count survives every
            // crash, where the stored envelope only knows the attempts released before.
            // One step, and capped: Redis's counter can be set to anything (XCLAIM … RETRYCOUNT), and adding the
            // stops one by one would keep every worker that reclaims the entry busy for as long as it says.
            $stops = max(1, $reclaimed[3] - 1);
            $envelope = new Envelope(
                $envelope->id,
                $envelope->message,
                $envelope->queue,
                $now,
                min(EnvelopeCodec::MAX_ATTEMPTS, $envelope->attempts + min($stops, EnvelopeCodec::MAX_ATTEMPTS)),
                $envelope->traceContext,
            );

            return $envelope->withReceipt($entry[0]);
        } catch (RedisException $exception) {
            throw QueueException::transport($exception);
        } finally {
            $this->pool->release($lease);
        }
    }

    /**
     * @throws QueueException           When the envelope has no receipt or Redis refuses the acknowledgement.
     * @throws InvalidArgumentException When the envelope's queue name is not a valid one.
     */
    #[\Override]
    public function acknowledge(Envelope $envelope): void
    {
        $receipt = $envelope->receipt ?? throw QueueException::notReceived($envelope);
        $stream = $this->options->stream($envelope->queue);

        $lease = $this->acquire();
        try {
            $redis = self::client($lease);
            $acked = [$redis->eval(self::ACKNOWLEDGE, [$stream, $this->options->group, $receipt], 1)];
            if ($acked[0] === false) {
                throw QueueException::refused($redis);
            }

            if ($acked[0] === 0) {
                // Another worker reclaimed and settled it while this one held it longer than the claim idle time.
                $this->alreadySettled($envelope, 'acknowledge');
            }
        } catch (RedisException $exception) {
            throw QueueException::transport($exception);
        } finally {
            $this->pool->release($lease);
        }
    }

    /**
     * @throws QueueException           When the envelope has no receipt, cannot be encoded, or Redis refuses it.
     * @throws InvalidArgumentException When the envelope's queue name is not a valid one.
     */
    #[\Override]
    public function release(Envelope $envelope, DateTimeImmutable $availableAt): void
    {
        $receipt = $envelope->receipt ?? throw QueueException::notReceived($envelope);
        $json = $this->encode($envelope->withNextAttempt($availableAt));

        $lease = $this->acquire();
        try {
            $redis = self::client($lease);
            $released = [$redis->eval(
                self::RELEASE,
                [
                    $this->options->stream($envelope->queue),
                    $this->options->delayed($envelope->queue),
                    $this->options->group,
                    $receipt,
                    $json,
                    (string) EnvelopeCodec::milliseconds($availableAt),
                    (string) EnvelopeCodec::milliseconds($this->clock->now()),
                ],
                2,
            )];
            if ($released[0] === false) {
                throw QueueException::refused($redis);
            }

            if ($released[0] === 0) {
                $this->alreadySettled($envelope, 'release');
            }
        } catch (RedisException $exception) {
            throw QueueException::transport($exception);
        } finally {
            $this->pool->release($lease);
        }
    }

    /**
     * A settle that found the delivery already settled elsewhere: the message was handled (or released) by the
     * worker that reclaimed it, so nothing is done, and it is logged, since it means a handler outlasted the
     * claim idle time.
     */
    private function alreadySettled(Envelope $envelope, string $operation): void
    {
        $this->observers->logger->warning('A delivery was already settled by another worker; this {operation} does nothing.', [
            'operation' => $operation,
            'queue' => $envelope->queue,
            'id' => $envelope->id,
            'entry' => $envelope->receipt,
        ]);
    }

    /**
     * A new entry for this consumer, waiting up to `$timeoutMs` milliseconds;
     * the consumer group is created on first use, from the start of the stream.
     *
     * @return array{string, string|null, string}|null The entry id, its envelope (null without one) and its raw fields.
     *
     * @throws RedisException
     * @throws QueueException When Redis refuses the read.
     */
    private function read(Redis $redis, string $stream, int $timeoutMs): ?array
    {
        // phpredis blocks 1 ms at least (0 would mean forever, a negative value is refused).
        $block = max(1, $timeoutMs);
        $result = [$redis->xReadGroup($this->options->group, $this->options->consumer, [$stream => '>'], 1, $block)];
        if ($result[0] === false && str_contains((string) $redis->getLastError(), 'NOGROUP')) {
            $redis->clearLastError();
            $redis->xGroup('CREATE', $stream, $this->options->group, '0', true);
            // Another worker may have created it first (BUSYGROUP): either way it exists now,
            // and that error must not be reported for a later command.
            $redis->clearLastError();
            $result = [$redis->xReadGroup(
                $this->options->group,
                $this->options->consumer,
                [$stream => '>'],
                1,
                $block,
            )];
        }

        if ($result[0] === false) {
            throw QueueException::refused($redis);
        }

        if (!is_array($result[0]) || !array_key_exists($stream, $result[0]) || !is_array($result[0][$stream])) {
            return null;
        }

        return StreamReply::firstEntry($result[0][$stream]);
    }

    /**
     * Moves an entry the codec refused out of the way, to the queue's
     * `:unreadable` stream with the reason, settles it, and reports it: a log
     * line (warning, or error for a class no handler allows and an unexpected
     * failure) and a counter. Neither carries the payload.
     *
     * @throws RedisException
     * @throws QueueException           When Redis refuses a command.
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    private function setAside(
        Redis $redis,
        string $queue,
        string $entryId,
        #[\SensitiveParameter]
        string $json,
        Unreadable $why,
    ): void {
        $stream = $this->options->stream($queue);
        try {
            // One script: capped (exact MAXLEN) copy, then settle and delete, so a stop in between leaves no copy.
            $setAside = [$redis->eval(
                self::SET_ASIDE,
                [
                    $stream,
                    $this->options->unreadable($queue),
                    $this->options->group,
                    $entryId,
                    (string) $this->options->unreadableMaxLength,
                    $json,
                    $why->reason->value,
                    $why->type ?? '',
                    $why->error ?? '',
                ],
                2,
            )];
            if ($setAside[0] === false) {
                throw QueueException::refused($redis);
            }
        } catch (RedisException $failure) {
            // Not chained: phpredis's own frame in it holds the entry (see QueueException::setAsideTransport()).
            throw QueueException::setAsideTransport($failure);
        }

        $context = [
            'queue' => $queue,
            'entry' => $entryId,
            'type' => $why->type,
            'reason' => $why->reason->value,
            // The exception's class, never its message: a message class may quote its input in one.
            'error' => $why->error,
        ];
        $message = 'Queue entry set aside as unreadable ({reason}).';
        match ($why->reason) {
            UnreadableReason::NotAllowed,
            UnreadableReason::Failed,
            UnreadableReason::Tampered,
                => $this->observers->logger->error($message, $context),
            UnreadableReason::Malformed, UnreadableReason::Rejected => $this->observers->logger->warning(
                $message,
                $context,
            ),
        };
        $this->observers->metrics?->increment(QueueObservers::UNREADABLE_METRIC, 1.0, [
            'queue' => $queue,
            'reason' => $why->reason->value,
        ]);
    }

    /**
     * @throws QueueException
     */
    private function encode(Envelope $envelope, bool $forDispatch = false): string
    {
        try {
            return $forDispatch ? $this->codec->encodeForDispatch($envelope) : $this->codec->encode($envelope);
        } catch (SerializerExceptionInterface|JsonException $exception) {
            throw QueueException::unencodable($envelope, $exception);
        }
    }

    /**
     * @throws QueueException When the pool has no healthy connection, or Redis fails while leasing.
     */
    private function acquire(): RedisConnectionInterface
    {
        try {
            return $this->pool->acquire();
        } catch (DatabaseExceptionInterface|RedisException $exception) {
            // The pool's client factory (connect) and its lease ping can raise a raw RedisException (S-B3-05).
            throw QueueException::transport($exception);
        }
    }

    /**
     * @throws QueueException When the pool does not hand out an ext-redis client.
     */
    private static function client(RedisConnectionInterface $lease): Redis
    {
        $client = $lease->client();

        return $client instanceof Redis ? $client : throw QueueException::unexpectedClient($client);
    }

    /**
     * @throws \Random\RandomException When the platform CSPRNG is unavailable.
     */
    private function newId(): string
    {
        return bin2hex(random_bytes(16));
    }

    /**
     * The W3C trace context of the code that dispatches.
     *
     * @return array<string, string>
     */
    private function traceContext(): array
    {
        $context = $this->tracer->currentContext();
        if ($context === null) {
            return [];
        }

        $carrier = [];
        $this->propagator->inject($context, $carrier);

        return $carrier;
    }
}
