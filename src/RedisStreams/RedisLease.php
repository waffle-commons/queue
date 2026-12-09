<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use Closure;
use Redis;
use RedisException;
use Waffle\Commons\Contracts\Data\Connection\RedisConnectionPoolInterface;
use Waffle\Commons\Contracts\Data\Exception\DatabaseExceptionInterface;
use Waffle\Commons\Queue\Exception\QueueException;

/**
 * The one lease sequence of the Redis driver (M-api-async-14): acquire a
 * connection from the contracts' pool, check it hands out an ext-redis client,
 * run the work on it, report a raw `RedisException` as the queue's transport
 * failure, and release the connection in every case.
 *
 * A failed acquire leases nothing, so nothing is released. A `QueueException`
 * the work throws (a refused command, a failed set-aside) passes unchanged.
 * Stateless: it holds the pool only.
 *
 * @internal The driver's own plumbing, not part of the queue's public API.
 */
final readonly class RedisLease
{
    public function __construct(
        private RedisConnectionPoolInterface $pool,
    ) {}

    /**
     * Runs `$work` on a leased client and returns its result.
     *
     * @template T of object|array|bool|null
     *
     * @param Closure(Redis): T $work
     *
     * @return T
     *
     * @throws QueueException When the pool has no healthy connection, hands out another client, or Redis fails.
     */
    public function fetch(Closure $work): object|array|bool|null
    {
        try {
            $lease = $this->pool->acquire();
        } catch (DatabaseExceptionInterface|RedisException $exception) {
            // The pool's client factory (connect) and its lease ping can raise a raw RedisException (S-B3-05).
            throw QueueException::transport($exception);
        }

        try {
            $client = $lease->client();
            if (!$client instanceof Redis) {
                throw QueueException::unexpectedClient($client);
            }

            return $work($client);
        } catch (RedisException $exception) {
            throw QueueException::transport($exception);
        } finally {
            $this->pool->release($lease);
        }
    }

    /**
     * Runs `$work`, which returns nothing, on a leased client.
     *
     * @param Closure(Redis): void $work
     *
     * @throws QueueException When the pool has no healthy connection, hands out another client, or Redis fails.
     */
    public function run(Closure $work): void
    {
        $this->fetch(static function (Redis $redis) use ($work): null {
            $work($redis);

            return null;
        });
    }
}
