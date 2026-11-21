<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use InvalidArgumentException;
use JsonException;
use Psr\Clock\ClockInterface;
use Redis;
use RedisException;
use Waffle\Commons\Contracts\Data\Connection\RedisConnectionInterface;
use Waffle\Commons\Contracts\Data\Connection\RedisConnectionPoolInterface;
use Waffle\Commons\Contracts\Data\Exception\DatabaseExceptionInterface;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\FailedMessage;
use Waffle\Commons\Contracts\Queue\FailedMessageStoreInterface;
use Waffle\Commons\Contracts\Serializer\Exception\SerializerExceptionInterface;
use Waffle\Commons\Queue\Envelope\Enum\UnreadableReason;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Envelope\Unreadable;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\QueueObservers;

use function array_key_exists;
use function array_keys;
use function is_array;
use function is_int;
use function is_string;
use function json_decode;
use function json_encode;

/**
 * The dead-letter store on Redis ([QUEUE-02]): a hash of failed messages by id
 * (`{prefix}failed`), each with its full envelope, the failure reason and the
 * instant, and a sorted set (`{prefix}failed:order`) that lists them oldest
 * first.
 *
 * A message stored again (it failed after being dispatched once more) replaces
 * its earlier record. A record is kept for the retention window (14 days by
 * default): each store() trims up to TRIM_BATCH older ones, in the same atomic
 * script. Trimming runs only when a message fails: a queue that stops failing
 * keeps its last dead letters until they are removed (`queue:failed --purge`). A record the codec can no longer read — its message class
 * is no longer handled — is left in place and skipped by `list()`, which logs
 * its id and the reason through the optional {@see QueueObservers}.
 */
final readonly class RedisFailedMessageStore implements FailedMessageStoreInterface
{
    /** How long a dead letter is kept: 14 days. */
    public const int DEFAULT_RETENTION_SECONDS = 1_209_600;

    /**
     * Stores a record and trims up to a batch of those past the retention window, atomically.
     * KEYS: the records, the order. ARGV: id, record, failed at (ms), cutoff (ms), batch.
     */
    private const string STORE = <<<'LUA'
        redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
        redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
        local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', '(' .. ARGV[4], 'LIMIT', 0, tonumber(ARGV[5]))
        for _, id in ipairs(expired) do
            redis.call('HDEL', KEYS[1], id)
            redis.call('ZREM', KEYS[2], id)
        end
        return #expired
        LUA;

    /** The most dead letters one store() trims: a backlog goes over several calls, never in one long script. */
    public const int TRIM_BATCH = 100;

    /**
     * Deletes a dead letter's record and its order entry, atomically (M-api-async-13).
     * KEYS: the records hash, the order set. ARGV: the envelope id.
     */
    private const string REMOVE = <<<'LUA'
        redis.call('HDEL', KEYS[1], ARGV[1])
        redis.call('ZREM', KEYS[2], ARGV[1])
        return 1
        LUA;

    /**
     * @param int $retentionSeconds How long a dead letter is kept; each store() trims the older ones.
     *
     * @throws InvalidArgumentException When the retention is not positive.
     */
    public function __construct(
        private RedisConnectionPoolInterface $pool,
        private EnvelopeCodec $codec,
        private ClockInterface $clock,
        private string $prefix = StreamOptions::DEFAULT_PREFIX,
        private int $retentionSeconds = self::DEFAULT_RETENTION_SECONDS,
        private QueueObservers $observers = new QueueObservers(),
    ) {
        if ($retentionSeconds < 1) {
            throw new InvalidArgumentException('The dead-letter retention must be at least 1 second.');
        }
    }

    /**
     * @throws QueueException When the envelope cannot be encoded or Redis refuses it.
     */
    #[\Override]
    public function store(Envelope $envelope, string $reason): void
    {
        $failedAt = EnvelopeCodec::milliseconds($this->clock->now());
        try {
            $record = json_encode(
                ['envelope' => $this->codec->encode($envelope), 'reason' => $reason, 'failed_at' => $failedAt],
                JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE,
            );
        } catch (SerializerExceptionInterface|JsonException $exception) {
            throw QueueException::unencodable($envelope, $exception);
        }

        $lease = $this->acquire();
        try {
            $redis = self::client($lease);
            $stored =
                $redis->eval(
                    self::STORE,
                    [
                        $this->records(),
                        $this->order(),
                        $envelope->id,
                        $record,
                        (string) $failedAt,
                        (string) ($failedAt - ($this->retentionSeconds * 1000)),
                        (string) self::TRIM_BATCH,
                    ],
                    2,
                ) !== false;
            if (!$stored) {
                throw QueueException::refused($redis);
            }
        } catch (RedisException $exception) {
            throw QueueException::transport($exception);
        } finally {
            $this->pool->release($lease);
        }
    }

    /**
     * @throws QueueException When Redis cannot be read.
     */
    #[\Override]
    public function list(int $limit = 100): array
    {
        if ($limit < 1) {
            return [];
        }

        $lease = $this->acquire();
        try {
            $redis = self::client($lease);
            $order = [$redis->zRange($this->order(), 0, $limit - 1)];
            if ($order[0] === false) {
                throw QueueException::refused($redis);
            }

            $ids = self::strings($order);
            if ($ids === []) {
                return [];
            }

            $records = [$redis->hMGet($this->records(), $ids)];
            if ($records[0] === false) {
                throw QueueException::refused($redis);
            }
        } catch (RedisException $exception) {
            throw QueueException::transport($exception);
        } finally {
            $this->pool->release($lease);
        }

        if (!is_array($records[0])) {
            return [];
        }

        $failed = [];
        foreach ($ids as $id) {
            $message = array_key_exists($id, $records[0]) && is_string($records[0][$id])
                ? $this->decode($records[0][$id])
                : 'missing';
            if ($message instanceof FailedMessage) {
                $failed[] = $message;

                continue;
            }

            // Skipped, never silently: the id and why, never the record's content.
            $this->observers->logger->warning('Dead letter skipped: it can no longer be read ({reason}).', [
                'id' => $id,
                'reason' => $message,
            ]);
        }

        return $failed;
    }

    /**
     * @throws QueueException When Redis refuses it.
     */
    #[\Override]
    public function remove(string $id): void
    {
        $lease = $this->acquire();
        try {
            $redis = self::client($lease);
            // One script (M-api-async-13): a stop between the two can no longer leave an order entry without a record.
            $removed = [$redis->eval(self::REMOVE, [$this->records(), $this->order(), $id], 2)];
            if ($removed[0] === false) {
                throw QueueException::refused($redis);
            }
        } catch (RedisException $exception) {
            throw QueueException::transport($exception);
        } finally {
            $this->pool->release($lease);
        }
    }

    private function records(): string
    {
        // `failed` is a reserved queue name (StreamOptions), so no queue's stream ever sits here.
        return $this->prefix . 'failed';
    }

    private function order(): string
    {
        return $this->prefix . 'failed:order';
    }

    /**
     * The failed message a record holds, or why it cannot be read: `malformed`
     * for a record that is not one, else the codec's reason for its envelope.
     */
    private function decode(string $record): FailedMessage|string
    {
        try {
            // json_decode() returns its result untyped: it is kept in a one-element
            // list and narrowed in place, never bound on its own.
            $decoded = [json_decode($record, true, 4, JSON_THROW_ON_ERROR)];
        } catch (JsonException) {
            return UnreadableReason::Malformed->value;
        }

        if (
            !is_array($decoded[0])
            || !array_key_exists('envelope', $decoded[0])
            || !is_string($decoded[0]['envelope'])
            || !array_key_exists('reason', $decoded[0])
            || !is_string($decoded[0]['reason'])
            || !array_key_exists('failed_at', $decoded[0])
            || !is_int($decoded[0]['failed_at'])
        ) {
            return UnreadableReason::Malformed->value;
        }

        $envelope = $this->codec->read($decoded[0]['envelope']);
        if ($envelope instanceof Unreadable) {
            return $envelope->reason->value;
        }

        $failedAt = EnvelopeCodec::instant($decoded[0]['failed_at']);
        if ($failedAt === null) {
            return UnreadableReason::Malformed->value;
        }

        return new FailedMessage($envelope, $decoded[0]['reason'], $failedAt);
    }

    /**
     * The strings of a reply list, in order.
     *
     * @param array{0: Redis|array|false} $reply
     *
     * @return list<string>
     */
    private static function strings(array $reply): array
    {
        if (!is_array($reply[0])) {
            return [];
        }

        $strings = [];
        foreach (array_keys($reply[0]) as $key) {
            if (!array_key_exists($key, $reply[0]) || !is_string($reply[0][$key])) {
                continue;
            }

            $strings[] = $reply[0][$key];
        }

        return $strings;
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
}
