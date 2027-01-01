<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\RedisStreams;

use PHPUnit\Framework\Attributes\CoversClass;
use ReflectionClass;
use Waffle\Commons\Contracts\Queue\QueueConsumerInterface;
use Waffle\Commons\Contracts\Queue\QueueDispatcherInterface;
use Waffle\Commons\Contracts\Telemetry\TextMapPropagatorInterface;
use Waffle\Commons\Contracts\Telemetry\TracerInterface;
use Waffle\Commons\Queue\RedisStreams\RedisLease;
use Waffle\Commons\Queue\RedisStreams\RedisStreamsConsumer;
use Waffle\Commons\Queue\RedisStreams\RedisStreamsDispatcher;
use Waffle\Commons\Queue\RedisStreams\RedisStreamsQueue;
use Waffle\Commons\Queue\RedisStreams\UnreadableEntries;
use WaffleTests\Commons\Queue\Fixture\MovableClock;
use WaffleTests\Commons\Queue\Fixture\SendInvoice;
use WaffleTests\Commons\Queue\RedisTestCase;

/**
 * M-api-async-07: the driver's two halves stand on their own, along the contracts' seams. The dispatcher alone
 * holds the telemetry pair; the consumer receives and settles what the dispatcher sent; the composite keeps its
 * name and its constructor.
 */
#[CoversClass(RedisStreamsDispatcher::class)]
#[CoversClass(RedisStreamsConsumer::class)]
#[CoversClass(UnreadableEntries::class)]
#[CoversClass(RedisLease::class)]
final class RedisStreamsSplitTest extends RedisTestCase
{
    public function testTheConsumerSettlesWhatTheDispatcherSentWithoutTheComposite(): void
    {
        $pool = self::pool();
        $lease = new RedisLease($pool);
        $clock = new MovableClock();
        $dispatcher = new RedisStreamsDispatcher($lease, self::codec(), $clock, $this->options());
        $consumer = new RedisStreamsConsumer($lease, self::codec(), $clock, $this->options());

        $dispatched = $dispatcher->dispatch(new SendInvoice('inv-1'), 'invoices');
        $received = $consumer->receive('invoices');

        static::assertNotNull($received);
        static::assertSame($dispatched->id, $received->id);
        $consumer->acknowledge($received);
        static::assertNull($consumer->receive('invoices'));
        static::assertSame(0, self::connect()->xLen($this->prefix . 'invoices'));
        static::assertSame($pool->acquired, $pool->released, 'Every lease is released.');
    }

    public function testEachHalfImplementsOneContractAndOnlyTheDispatcherHoldsTheTelemetryPair(): void
    {
        static::assertSame(
            [QueueDispatcherInterface::class],
            new ReflectionClass(RedisStreamsDispatcher::class)->getInterfaceNames(),
        );
        static::assertSame(
            [QueueConsumerInterface::class],
            new ReflectionClass(RedisStreamsConsumer::class)->getInterfaceNames(),
        );
        static::assertSame(
            [],
            array_values(array_filter(
                self::parameterTypes(RedisStreamsConsumer::class),
                static fn(string $type): bool => (
                    $type === TracerInterface::class
                    || $type === TextMapPropagatorInterface::class
                ),
            )),
            'The consumer takes no telemetry collaborator.',
        );
        static::assertContains(TracerInterface::class, self::parameterTypes(RedisStreamsDispatcher::class));
    }

    public function testTheCompositeKeepsItsConstructor(): void
    {
        $constructor = new ReflectionClass(RedisStreamsQueue::class)->getConstructor();

        static::assertNotNull($constructor);
        static::assertSame(
            ['pool', 'codec', 'clock', 'options', 'tracer', 'propagator', 'observers'],
            array_map(
                static fn(\ReflectionParameter $parameter): string => $parameter->name,
                $constructor->getParameters(),
            ),
        );
    }

    /**
     * @param class-string $class
     *
     * @return list<string>
     */
    private static function parameterTypes(string $class): array
    {
        $constructor = new ReflectionClass($class)->getConstructor();
        if ($constructor === null) {
            return [];
        }

        $types = [];
        foreach ($constructor->getParameters() as $parameter) {
            $types[] = (string) $parameter->getType();
        }

        return $types;
    }
}
