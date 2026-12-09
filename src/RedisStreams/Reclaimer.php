<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use Redis;
use RedisException;
use Waffle\Commons\Queue\Exception\QueueException;

use function array_key_exists;
use function is_array;
use function is_int;
use function is_string;
use function max;
use function str_contains;

/**
 * Finds the oldest delivery a worker left unsettled longer than the claim idle time, claims it for this
 * consumer, and says how many times Redis delivered it, so each stopped worker counts as a failed attempt.
 *
 * @internal Used by {@see RedisStreamsConsumer}.
 */
final readonly class Reclaimer
{
    public function __construct(
        private StreamOptions $options,
    ) {}

    /**
     * The oldest delivery left unsettled longer than the claim idle time, now
     * claimed by this consumer.
     *
     * @return array{string, string|null, string, int}|null The entry id, its envelope (null without one), its raw fields and how many times Redis delivered it.
     *
     * @throws RedisException
     * @throws QueueException When Redis refuses the claim.
     */
    public function claim(Redis $redis, string $stream): ?array
    {
        // One XAUTOCLAIM scans at most COUNT x 10 pending entries (Redis 7), so
        // deliveries still held at the head of the pending list would hide an
        // abandoned one behind them: the scan goes on from the returned cursor
        // until it claims an entry or comes back to 0-0.
        $cursor = '0-0';
        do {
            // phpredis answers untyped: the reply is kept in a one-element list and
            // narrowed in place, never bound on its own.
            $claimed = [$redis->xAutoClaim(
                $stream,
                $this->options->group,
                $this->options->consumer,
                $this->options->claimIdleMs,
                $cursor,
                1,
            )];
            if ($claimed[0] === false) {
                if (!str_contains((string) $redis->getLastError(), 'NOGROUP')) {
                    throw QueueException::refused($redis);
                }

                // No group yet: read() creates it.
                $redis->clearLastError();

                return null;
            }

            if (!is_array($claimed[0]) || !array_key_exists(0, $claimed[0]) || !is_string($claimed[0][0])) {
                return null;
            }

            $cursor = $claimed[0][0];
            $entry = array_key_exists(1, $claimed[0]) && is_array($claimed[0][1])
                ? StreamReply::firstEntry($claimed[0][1])
                : null;
        } while ($entry === null && $cursor !== '0-0');

        return (
            $entry === null ? null : [$entry[0], $entry[1], $entry[2], $this->deliveries($redis, $stream, $entry[0])]
        );
    }

    /**
     * How many times the pending entry was delivered, as Redis counts it: 1 for its first delivery, one more
     * for each reclaim. 1 when Redis does not say.
     *
     * @throws RedisException
     */
    private function deliveries(Redis $redis, string $stream, string $entryId): int
    {
        // phpredis answers untyped: the reply is kept in a one-element list and narrowed in place.
        $pending = [$redis->xPending($stream, $this->options->group, $entryId, $entryId, 1)];
        if (
            !is_array($pending[0])
            || !array_key_exists(0, $pending[0])
            || !is_array($pending[0][0])
            || !array_key_exists(3, $pending[0][0])
            || !is_int($pending[0][0][3])
        ) {
            return 1;
        }

        return max(1, $pending[0][0][3]);
    }
}
