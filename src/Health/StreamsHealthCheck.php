<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\Health;

use IgorPhp\IgorBundle\Attribute\WorkerSafe;
use InvalidArgumentException;
use Redis;
use Throwable;
use Waffle\Commons\Contracts\Data\Connection\RedisConnectionPoolInterface;
use Waffle\Commons\Contracts\Health\HealthCheckInterface;
use Waffle\Commons\Contracts\Health\HealthResult;
use Waffle\Commons\Contracts\Queue\QueueDispatcherInterface;
use Waffle\Commons\Queue\Exception\InvalidQueueNameException;
use Waffle\Commons\Queue\RedisStreams\StreamOptions;

/**
 * Probes the Redis Streams driver for `/readyz` ([OPS-01], RFC-023 §3.3): one `XLEN` on the queue's own
 * stream, through a leased connection. It exercises the key and the permissions the driver uses, costs
 * one read round trip, and reports how many messages wait. Critical by default, as it is for consumers.
 *
 * The probe keeps a read timeout of its own, whatever the leased client was built with: a pool without
 * one (as `queue:work`'s may be) would otherwise let a silent Redis hold `/readyz` for
 * `default_socket_timeout`. An equivalent setting is restored before the lease goes back to the pool.
 */
final readonly class StreamsHealthCheck implements HealthCheckInterface
{
    public const float DEFAULT_TIMEOUT_SECONDS = 0.5;

    /**
     * @throws InvalidArgumentException When the timeout is not positive.
     */
    public function __construct(
        private RedisConnectionPoolInterface $pool,
        private StreamOptions $options,
        private string $queue = QueueDispatcherInterface::DEFAULT_QUEUE,
        private string $name = 'queue',
        private bool $critical = true,
        private float $timeoutSeconds = self::DEFAULT_TIMEOUT_SECONDS,
    ) {
        if ($timeoutSeconds <= 0.0) {
            throw new InvalidArgumentException('The queue probe timeout must be positive.');
        }
    }

    #[\Override]
    public function name(): string
    {
        return $this->name;
    }

    #[\Override]
    public function isCritical(): bool
    {
        return $this->critical;
    }

    #[\Override]
    #[WorkerSafe(
        reason: 'sets the leased client\'s read timeout for one XLEN and restores an equivalent timeout in finally, before the lease goes back; no worker memory is mutated',
    )]
    public function check(): HealthResult
    {
        // The contract forbids throwing: every failure below is reported as down, with the reason.
        try {
            $lease = $this->pool->acquire();
        } catch (Throwable $e) {
            return HealthResult::down('The queue could not lease a Redis connection: ' . $e->getMessage());
        }

        try {
            $client = $lease->client();
            if (!$client instanceof Redis) {
                return HealthResult::down('The pool did not hand out an ext-redis client.');
            }

            $previous = $client->getReadTimeout();
            $client->setOption(Redis::OPT_READ_TIMEOUT, $this->timeoutSeconds);
            try {
                $length = $client->xLen($this->options->stream($this->queue));
            } finally {
                $client->setOption(Redis::OPT_READ_TIMEOUT, $previous > 0.0 ? $previous : self::defaultSocketTimeout());
            }

            return is_int($length)
                ? HealthResult::up($length . ' message(s) waiting')
                : HealthResult::down('Redis refused XLEN on the queue stream.');
        } catch (InvalidQueueNameException $e) {
            // A configuration error, not a Redis failure.
            return HealthResult::down('The probe\'s queue name is not a valid one: ' . $e->getMessage());
        } catch (Throwable $e) {
            return HealthResult::down('Redis failed on the queue stream: ' . $e->getMessage());
        } finally {
            $this->pool->release($lease);
        }
    }

    /**
     * The timeout given back to a client built without a read timeout. phpredis reports such a client's read
     * timeout as 0.0, but writing 0.0 back sets a zero timeout and breaks its next read: the probe restores
     * `default_socket_timeout` as it reads now (no timeout when it is not positive). A worker that changes that
     * setting after the connection was opened gets the new value, where phpredis kept the old one.
     */
    private static function defaultSocketTimeout(): float
    {
        $seconds = filter_var(ini_get('default_socket_timeout'), FILTER_VALIDATE_FLOAT);

        return is_float($seconds) && $seconds > 0.0 ? $seconds : -1.0;
    }
}
