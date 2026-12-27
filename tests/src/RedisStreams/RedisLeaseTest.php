<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\RedisStreams;

use ArrayObject;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use Redis;
use RedisException;
use stdClass;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\RedisStreams\RedisLease;
use WaffleTests\Commons\Queue\AbstractTestCase as TestCase;
use WaffleTests\Commons\Queue\Fixture\RedisPool;
use WaffleTests\Commons\Queue\Fixture\UnhealthyPoolException;

/**
 * M-api-async-14: the one lease sequence every Redis operation of the queue runs (acquire, the client check, the
 * transport mapping, the release in `finally`). No test here talks to a server: the client is never connected.
 */
#[CoversClass(RedisLease::class)]
#[CoversClass(QueueException::class)]
#[RequiresPhpExtension('redis')]
final class RedisLeaseTest extends TestCase
{
    public function testTheWorkGetsTheLeasedClientAndItsResultIsReturned(): void
    {
        $client = new Redis();
        $pool = new RedisPool(static fn(): Redis => $client);

        $result = new RedisLease($pool)->fetch(static fn(Redis $redis): array => [$redis === $client]);

        static::assertSame([true], $result);
        static::assertSame(1, $pool->acquired);
        static::assertSame(1, $pool->released, 'The lease is released.');
    }

    public function testRunLeasesAndReleasesForAWorkWithoutAResult(): void
    {
        $pool = new RedisPool(static fn(): Redis => new Redis());
        $ran = new ArrayObject();

        new RedisLease($pool)->run(static function (Redis $redis) use ($ran): void {
            $ran->append($redis);
        });

        static::assertCount(1, $ran);
        static::assertSame(1, $pool->released);
    }

    public function testARedisExceptionInTheWorkIsATransportFailureAndTheLeaseIsReleased(): void
    {
        $pool = new RedisPool(static fn(): Redis => new Redis());

        try {
            new RedisLease($pool)->run(static function (Redis $redis): never {
                throw new RedisException('read error on connection');
            });
            static::fail('The work failed.');
        } catch (QueueException $exception) {
            static::assertSame('The queue transport failed: read error on connection', $exception->getMessage());
            static::assertNull($exception->getPrevious(), "phpredis's frames would hold the command's arguments.");
        }

        static::assertSame(1, $pool->released, 'The lease is released all the same.');
    }

    public function testAQueueExceptionInTheWorkPassesUnchangedAndTheLeaseIsReleased(): void
    {
        $pool = new RedisPool(static fn(): Redis => new Redis());
        $refused = new QueueException('Redis refused the command: ERR.');

        try {
            new RedisLease($pool)->run(static function (Redis $redis) use ($refused): never {
                throw $refused;
            });
            static::fail('The work failed.');
        } catch (QueueException $exception) {
            static::assertSame($refused, $exception);
        }

        static::assertSame(1, $pool->released);
    }

    public function testAnotherClientIsRefusedBeforeTheWorkRunsAndTheLeaseIsReleased(): void
    {
        $pool = new RedisPool(static fn(): object => new stdClass());
        $ran = new ArrayObject();

        try {
            new RedisLease($pool)->run(static function (Redis $redis) use ($ran): void {
                $ran->append($redis);
            });
            static::fail('Only an ext-redis client is accepted.');
        } catch (QueueException $exception) {
            static::assertSame(
                'The Redis pool hands out a "stdClass", not an ext-redis client.',
                $exception->getMessage(),
            );
        }

        static::assertCount(0, $ran, 'The work never sees another client.');
        static::assertSame(1, $pool->released);
    }

    public function testAFailedAcquireIsATransportFailureWithNothingToRelease(): void
    {
        foreach ([new UnhealthyPoolException(), new RedisException('No healthy client.')] as $failure) {
            $pool = new RedisPool(static function () use ($failure): never {
                throw $failure;
            });

            try {
                new RedisLease($pool)->run(static function (Redis $redis): void {});
                static::fail('The acquire failed.');
            } catch (QueueException $exception) {
                static::assertSame('The queue transport failed: No healthy client.', $exception->getMessage());
                static::assertSame($failure, $exception->getPrevious());
            }

            static::assertSame(0, $pool->released, 'Nothing was leased, so nothing is released.');
        }
    }
}
