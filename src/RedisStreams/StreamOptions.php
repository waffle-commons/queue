<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use InvalidArgumentException;

use function in_array;
use function mb_substr;
use function preg_match;
use function sprintf;

/**
 * Where and how the Redis Streams queue keeps its messages ([QUEUE-02]).
 *
 * Each queue is one stream (`{prefix}{queue}`) read by one consumer group; a
 * queue name keeps to letters, digits, `.`, `_` and `-`, so it never produces
 * another queue's keys, and `failed` is reserved for the dead-letter store;
 * delayed messages wait in a sorted set (`{prefix}{queue}:delayed`) until they
 * are due, and entries no allowed message class matches are set aside in
 * `{prefix}{queue}:unreadable`, which keeps the most recent `unreadableMaxLength`
 * of them. The consumer name identifies one worker process
 * within the group: give each process its own (host name and process id).
 */
final class StreamOptions
{
    public const string DEFAULT_PREFIX = 'waffle:queue:';

    public const string DEFAULT_GROUP = 'waffle';

    /** How long a delivery may stay unacknowledged before another worker reclaims it. */
    public const int DEFAULT_CLAIM_IDLE_MS = 60_000;

    /** How many due delayed messages one receive moves into the stream. */
    public const int DEFAULT_PROMOTE_BATCH = 100;

    /** How many set-aside entries a queue's `:unreadable` stream keeps, the most recent ones. */
    public const int DEFAULT_UNREADABLE_MAX_LENGTH = 10_000;

    /**
     * @throws InvalidArgumentException When a name is empty or a bound is not positive.
     */
    public function __construct(
        public private(set) string $consumer {
            set(string $value) {
                $this->consumer = self::name($value, 'consumer');
            }
        },
        public private(set) string $prefix = self::DEFAULT_PREFIX {
            set(string $value) {
                $this->prefix = self::name($value, 'prefix');
            }
        },
        public private(set) string $group = self::DEFAULT_GROUP {
            set(string $value) {
                $this->group = self::name($value, 'group');
            }
        },
        public private(set) int $claimIdleMs = self::DEFAULT_CLAIM_IDLE_MS {
            set(int $value) {
                $this->claimIdleMs = self::positive($value, 'claimIdleMs');
            }
        },
        public private(set) int $promoteBatch = self::DEFAULT_PROMOTE_BATCH {
            set(int $value) {
                $this->promoteBatch = self::positive($value, 'promoteBatch');
            }
        },
        public private(set) int $unreadableMaxLength = self::DEFAULT_UNREADABLE_MAX_LENGTH {
            set(int $value) {
                $this->unreadableMaxLength = self::positive($value, 'unreadableMaxLength');
            }
        },
    ) {}

    /** A queue name: letters, digits, `.`, `_` and `-`, at most 200 characters. No `:`, so no name produces another queue's keys. */
    public const string QUEUE_NAME_PATTERN = '/^[A-Za-z0-9._-]{1,200}$/D';

    /** The queue names the driver keeps for itself: `failed` is the dead-letter store's hash. */
    public const array RESERVED_QUEUE_NAMES = ['failed'];

    /**
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    public function stream(string $queue): string
    {
        return $this->prefix . self::queue($queue);
    }

    /**
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    public function delayed(string $queue): string
    {
        return $this->prefix . self::queue($queue) . ':delayed';
    }

    /**
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    public function unreadable(string $queue): string
    {
        return $this->prefix . self::queue($queue) . ':unreadable';
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function queue(string $queue): string
    {
        if (preg_match(self::QUEUE_NAME_PATTERN, $queue) !== 1) {
            throw new InvalidArgumentException(sprintf('A queue name keeps to letters, digits, ".", "_" and "-" (at most 200), "%s" given.', mb_substr(
                $queue,
                0,
                64,
            )));
        }

        if (in_array($queue, self::RESERVED_QUEUE_NAMES, true)) {
            throw new InvalidArgumentException(sprintf('A queue name must not be "%s": it is reserved.', $queue));
        }

        return $queue;
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function name(string $value, string $option): string
    {
        if ($value === '') {
            throw new InvalidArgumentException('The stream option "' . $option . '" must not be empty.');
        }

        return $value;
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function positive(int $value, string $option): int
    {
        if ($value < 1) {
            throw new InvalidArgumentException('The stream option "' . $option . '" must be at least 1.');
        }

        return $value;
    }
}
