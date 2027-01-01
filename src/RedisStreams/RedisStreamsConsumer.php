<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use DateTimeImmutable;
use InvalidArgumentException;
use JsonException;
use Psr\Clock\ClockInterface;
use Redis;
use RedisException;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\QueueConsumerInterface;
use Waffle\Commons\Contracts\Serializer\Exception\SerializerExceptionInterface;
use Waffle\Commons\Queue\Envelope\Enum\UnreadableReason;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Envelope\Unreadable;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\QueueObservers;

use function array_key_exists;
use function is_array;
use function max;
use function min;
use function str_contains;

/**
 * The consumer half of the Redis Streams driver (M-api-async-07): receive,
 * acknowledge, release. {@see RedisStreamsQueue} documents the behaviour; this
 * class carries it, the dispatcher half being {@see RedisStreamsDispatcher}.
 *
 * Stateless between calls: every operation leases its connection through the
 * {@see RedisLease} and releases it.
 *
 * @internal Use {@see RedisStreamsQueue}, the driver's public class.
 */
final readonly class RedisStreamsConsumer implements QueueConsumerInterface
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

    public function __construct(
        private RedisLease $lease,
        private EnvelopeCodec $codec,
        private ClockInterface $clock,
        private StreamOptions $options,
        private QueueObservers $observers = new QueueObservers(),
    ) {}

    /**
     * @throws QueueException           When Redis cannot be read.
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    #[\Override]
    public function receive(string $queue, int $timeoutMs = 0): ?Envelope
    {
        $stream = $this->options->stream($queue);

        return $this->lease->fetch(
            /**
             * @throws RedisException
             * @throws QueueException           When Redis refuses a command.
             * @throws InvalidArgumentException When the queue name is not a valid one.
             */
            function (Redis $redis) use ($queue, $stream, $timeoutMs): ?Envelope {
                $now = $this->clock->now();
                $this->promote($redis, $queue, $stream, $now);

                $reclaimed = new Reclaimer($this->options)->claim($redis, $stream);
                $entry = $reclaimed === null
                    ? $this->read($redis, $stream, $timeoutMs)
                    : [$reclaimed[0], $reclaimed[1], $reclaimed[2]];
                if ($entry === null) {
                    return null;
                }

                // No envelope field: not a message at all. Set aside with its raw fields, like any unreadable
                // entry, so it never stays pending.
                if ($entry[1] === null) {
                    new UnreadableEntries($this->options, $this->observers)->setAside(
                        $redis,
                        $queue,
                        $entry[0],
                        $entry[2],
                        new Unreadable(UnreadableReason::Malformed),
                    );

                    return null;
                }

                $envelope = $this->codec->read($entry[1]);
                // An envelope that names another queue than the stream it was read from would be settled on
                // that other queue's keys: it is set aside instead, never handed out.
                if (!$envelope instanceof Unreadable && $envelope->queue !== $queue) {
                    $envelope = new Unreadable(UnreadableReason::Malformed, $envelope->message::class);
                }

                if ($envelope instanceof Unreadable) {
                    new UnreadableEntries($this->options, $this->observers)->setAside(
                        $redis,
                        $queue,
                        $entry[0],
                        $entry[1],
                        $envelope,
                    );

                    return null;
                }

                if ($reclaimed === null) {
                    return $envelope->withReceipt($entry[0]);
                }

                return self::afterStops($envelope, $now, $reclaimed[3])->withReceipt($entry[0]);
            },
        );
    }

    /**
     * @return bool True when this call settled the delivery; false when another worker had settled it already.
     *
     * @throws QueueException           When the envelope has no receipt or Redis refuses the acknowledgement.
     * @throws InvalidArgumentException When the envelope's queue name is not a valid one.
     */
    #[\Override]
    public function acknowledge(Envelope $envelope): bool
    {
        $receipt = $envelope->receipt ?? throw QueueException::notReceived($envelope);
        $stream = $this->options->stream($envelope->queue);

        return $this->lease->fetch(
            /** @throws QueueException When Redis refuses the script. */
            function (Redis $redis) use ($envelope, $stream, $receipt): bool {
                $acked = [$redis->eval(self::ACKNOWLEDGE, [$stream, $this->options->group, $receipt], 1)];
                if ($acked[0] === false) {
                    throw QueueException::refused($redis);
                }

                if ($acked[0] !== 1) {
                    // Another worker reclaimed and settled it while this one held it longer than the claim idle time.
                    $this->alreadySettled($envelope, 'acknowledge');

                    return false;
                }

                return true;
            },
        );
    }

    /**
     * @return bool True when this call settled the delivery and queued its next attempt; false when another worker
     *              had settled it already: nothing is queued.
     *
     * @throws QueueException           When the envelope has no receipt, cannot be encoded, or Redis refuses it.
     * @throws InvalidArgumentException When the envelope's queue name is not a valid one.
     */
    #[\Override]
    public function release(Envelope $envelope, DateTimeImmutable $availableAt): bool
    {
        $receipt = $envelope->receipt ?? throw QueueException::notReceived($envelope);
        $json = $this->encode($envelope->withNextAttempt($availableAt));

        return $this->lease->fetch(
            /**
             * @throws QueueException           When Redis refuses the script.
             * @throws InvalidArgumentException When the envelope's queue name is not a valid one.
             */
            function (Redis $redis) use ($envelope, $availableAt, $receipt, $json): bool {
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

                if ($released[0] !== 1) {
                    $this->alreadySettled($envelope, 'release');

                    return false;
                }

                return true;
            },
        );
    }

    /**
     * Moves the delayed messages that are due into the stream.
     *
     * @throws RedisException
     * @throws QueueException           When Redis refuses the script.
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    private function promote(Redis $redis, string $queue, string $stream, DateTimeImmutable $now): void
    {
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
    }

    /**
     * A reclaimed delivery was left unsettled by a worker that stopped: each such stop counts as a failed
     * attempt. Redis counts the deliveries itself (XPENDING), so the count survives every crash, where the
     * stored envelope only knows the attempts released before.
     * One step, and capped: Redis's counter can be set to anything (XCLAIM … RETRYCOUNT), and adding the stops
     * one by one would keep every worker that reclaims the entry busy for as long as it says.
     */
    private static function afterStops(Envelope $envelope, DateTimeImmutable $now, int $deliveries): Envelope
    {
        $stops = max(1, $deliveries - 1);

        return new Envelope(
            $envelope->id,
            $envelope->message,
            $envelope->queue,
            $now,
            min(EnvelopeCodec::MAX_ATTEMPTS, $envelope->attempts + min($stops, EnvelopeCodec::MAX_ATTEMPTS)),
            $envelope->traceContext,
        );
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
     * @throws QueueException When the envelope cannot be encoded.
     */
    private function encode(Envelope $envelope): string
    {
        try {
            return $this->codec->encode($envelope);
        } catch (SerializerExceptionInterface|JsonException $exception) {
            throw QueueException::unencodable($envelope, $exception);
        }
    }
}
