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

            $started = hrtime(true);
            $result = new StreamsHealthCheck(
                new RedisPool(static fn(): Redis => $redis),
                new StreamOptions('worker-1', $this->prefix),
            )->check();
            $elapsedMs = (hrtime(true) - $started) / 1_000_000;

            static::assertSame(HealthStatus::Down, $result->status);
            static::assertLessThan(1_500, $elapsedMs, 'The probe gives up within its own timeout.');
            static::assertSame(
                3.0,
                $redis->getReadTimeout(),
                'The client gets back the timeout in effect, default_socket_timeout.',
            );
        } finally {
            if (is_string($previous)) {
                ini_set('default_socket_timeout', $previous);
            }

            fclose($server);
        }
    }

    /**
     * A client built without a read timeout (phpredis reports 0.0: `default_socket_timeout` applies) goes
     * back to the pool still usable. Writing that 0.0 back would set a zero timeout, and the next command
     * on the pooled client would fail at once.
     */
    public function testAClientWithoutAReadTimeoutStaysUsableAfterTheProbe(): void
    {
        $redis = self::connect();
        static::assertSame(0.0, $redis->getReadTimeout());

        $result = new StreamsHealthCheck(
            new RedisPool(static fn(): Redis => $redis),
            new StreamOptions('worker-1', $this->prefix),
        )->check();

        static::assertSame(HealthStatus::Up, $result->status);
        static::assertTrue($redis->ping(), 'The next command on the pooled client succeeds.');
        static::assertSame(
            filter_var(ini_get('default_socket_timeout'), FILTER_VALIDATE_FLOAT),
            $redis->getReadTimeout(),
            'The client keeps the timeout it had in effect.',
        );
    }

    public function testAClientWithItsOwnReadTimeoutGetsItBack(): void
    {
        $redis = self::connect();
        $redis->setOption(Redis::OPT_READ_TIMEOUT, 2.5);

        $result = new StreamsHealthCheck(
            new RedisPool(static fn(): Redis => $redis),
            new StreamOptions('worker-1', $this->prefix),
        )->check();

        static::assertSame(HealthStatus::Up, $result->status);
        static::assertSame(2.5, $redis->getReadTimeout());
        static::assertTrue($redis->ping());
    }

    public function testRefusesATimeoutThatIsNotPositive(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('The queue probe timeout must be positive.');

        new StreamsHealthCheck(self::pool(), new StreamOptions('worker-1', $this->prefix), timeoutSeconds: 0.0);
    }

    public function testAnInvalidQueueNameIsAConfigurationErrorNotARedisFailure(): void
    {
        $result = new StreamsHealthCheck(self::pool(), new StreamOptions('worker-1', $this->prefix), 'failed')->check();

        static::assertSame(HealthStatus::Down, $result->status);
        static::assertStringStartsWith("The probe's queue name is not a valid one: ", $result->detail);
    }

    public function testNamedQueueAndCriticalByDefault(): void
    {
        $check = new StreamsHealthCheck(self::pool(), new StreamOptions('worker-1', $this->prefix));

        static::assertSame('queue', $check->name());
        static::assertTrue($check->isCritical());
    }
}
