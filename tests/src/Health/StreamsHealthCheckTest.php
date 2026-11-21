<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Health;

use InvalidArgumentException;
use PHPUnit\Framework\Attributes\CoversClass;
use Redis;
use RuntimeException;
use stdClass;
use Waffle\Commons\Contracts\Data\Connection\RedisConnectionPoolInterface;
use Waffle\Commons\Contracts\Health\Enum\HealthStatus;
use Waffle\Commons\Queue\Health\StreamsHealthCheck;
use Waffle\Commons\Queue\RedisStreams\StreamOptions;
use WaffleTests\Commons\Queue\Fixture\RedisPool;
use WaffleTests\Commons\Queue\RedisTestCase;

#[CoversClass(StreamsHealthCheck::class)]
final class StreamsHealthCheckTest extends RedisTestCase
{
    public function testUpWithTheNumberOfWaitingMessages(): void
    {
        $options = new StreamOptions('worker-1', $this->prefix);
        self::connect()->xAdd($options->stream('invoices'), '*', ['payload' => '{}']);

        $result = new StreamsHealthCheck(self::pool(), $options, 'invoices')->check();

        static::assertSame(HealthStatus::Up, $result->status);
        static::assertSame('1 message(s) waiting', $result->detail);
    }

    public function testUpOnAQueueThatNeverReceivedAMessage(): void
    {
        $result = new StreamsHealthCheck(self::pool(), new StreamOptions('worker-1', $this->prefix))->check();

        static::assertSame(HealthStatus::Up, $result->status);
        static::assertSame('0 message(s) waiting', $result->detail);
    }

    public function testDownWhenThePoolCannotLease(): void
    {
        $pool = $this->createStub(RedisConnectionPoolInterface::class);
        $pool->method('acquire')->willThrowException(new RuntimeException('Connection refused'));

        $result = new StreamsHealthCheck($pool, new StreamOptions('worker-1', $this->prefix))->check();

        static::assertSame(HealthStatus::Down, $result->status);
        static::assertStringContainsString('Connection refused', $result->detail);
    }

    public function testDownWhenThePoolHandsOutAnotherClient(): void
    {
        $pool = new RedisPool(static fn(): object => new stdClass());

        $result = new StreamsHealthCheck($pool, new StreamOptions('worker-1', $this->prefix))->check();

        static::assertSame(HealthStatus::Down, $result->status);
        static::assertStringContainsString('ext-redis', $result->detail);
    }

    /**
     * The probe keeps its own timeout, whatever read timeout the leased client has: a Redis that accepts
     * the connection and never answers is reported down within that timeout, not after
     * `default_socket_timeout`, and the client gets its own setting back.
     */
    public function testAServerThatNeverAnswersIsDownWithinTheProbeTimeout(): void
    {
        $server = stream_socket_server('tcp://127.0.0.1:0');
        static::assertIsResource($server);
        $address = stream_socket_get_name($server, false);
        static::assertIsString($address);
        $previous = ini_set('default_socket_timeout', '3');

        try {
            $redis = new Redis();
            $redis->connect('127.0.0.1', (int) substr($address, (int) strrpos($address, ':') + 1), 1.0);
            $before = $redis->getOption(Redis::OPT_READ_TIMEOUT);

            $started = hrtime(true);
            $result = new StreamsHealthCheck(
                new RedisPool(static fn(): Redis => $redis),
                new StreamOptions('worker-1', $this->prefix),
            )->check();
            $elapsedMs = (hrtime(true) - $started) / 1_000_000;

            static::assertSame(HealthStatus::Down, $result->status);
            static::assertLessThan(1_500, $elapsedMs, 'The probe gives up within its own timeout.');
            static::assertSame(
                $before,
                $redis->getOption(Redis::OPT_READ_TIMEOUT),
                'The client gets its read timeout back.',
            );
        } finally {
            if (is_string($previous)) {
                ini_set('default_socket_timeout', $previous);
            }

            fclose($server);
        }
    }

    public function testRefusesATimeoutThatIsNotPositive(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('The queue probe timeout must be positive.');

        new StreamsHealthCheck(self::pool(), new StreamOptions('worker-1', $this->prefix), timeoutSeconds: 0.0);
    }

    public function testNamedQueueAndCriticalByDefault(): void
    {
        $check = new StreamsHealthCheck(self::pool(), new StreamOptions('worker-1', $this->prefix));

        static::assertSame('queue', $check->name());
        static::assertTrue($check->isCritical());
    }
}
