<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\RedisStreams;

use DateTimeImmutable;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\CoversClass;
use Redis;
use RedisException;
use stdClass;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\MessageInterface;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\QueueObservers;
use Waffle\Commons\Queue\RedisStreams\RedisFailedMessageStore;
use WaffleTests\Commons\Queue\Fixture\InvoiceSerializer;
use WaffleTests\Commons\Queue\Fixture\MovableClock;
use WaffleTests\Commons\Queue\Fixture\RecordingLogger;
use WaffleTests\Commons\Queue\Fixture\RedisPool;
use WaffleTests\Commons\Queue\Fixture\SendInvoice;
use WaffleTests\Commons\Queue\Fixture\UnhealthyPoolException;
use WaffleTests\Commons\Queue\RedisTestCase;

use function is_array;
use function is_string;
use function preg_match;

#[CoversClass(RedisFailedMessageStore::class)]
#[CoversClass(QueueException::class)]
final class RedisFailedMessageStoreTest extends RedisTestCase
{
    /**
     * [QUEUE-02] acceptance: a failed message lands in the dead-letter store with
     * its full envelope — id, attempts, trace context — and the reason.
     */
    public function testKeepsTheFullEnvelopeTheReasonAndTheInstant(): void
    {
        $store = new RedisFailedMessageStore(self::pool(), self::codec(), new MovableClock(), $this->prefix);
        $envelope = self::envelope('msg-1', 3);

        $store->store($envelope, 'RuntimeException: the PDF renderer timed out');

        $failed = $store->list();
        static::assertCount(1, $failed);
        $first = $failed[0] ?? null;
        static::assertNotNull($first);
        static::assertSame('msg-1', $first->envelope->id);
        static::assertSame(3, $first->envelope->attempts);
        static::assertSame($envelope->traceContext, $first->envelope->traceContext);
        static::assertEquals(new SendInvoice('inv-1'), $first->envelope->message);
        static::assertSame('RuntimeException: the PDF renderer timed out', $first->reason);
        static::assertSame('2026-10-10T09:00:00+00:00', $first->failedAt->format(DATE_ATOM));
    }

    public function testListsOldestFirstWithinTheLimit(): void
    {
        $clock = new MovableClock();
        $store = new RedisFailedMessageStore(self::pool(), self::codec(), $clock, $this->prefix);
        $store->store(self::envelope('msg-1'), 'first');
        $clock->advance('+1 second');
        $store->store(self::envelope('msg-2'), 'second');
        $clock->advance('+1 second');
        $store->store(self::envelope('msg-1'), 'failed again');

        static::assertSame(
            ['second', 'failed again'],
            array_map(static fn($failed): string => $failed->reason, $store->list()),
        );
        static::assertCount(1, $store->list(1));
        static::assertSame([], $store->list(0));
    }

    public function testForgetsARemovedMessage(): void
    {
        $store = new RedisFailedMessageStore(self::pool(), self::codec(), new MovableClock(), $this->prefix);
        $store->store(self::envelope('msg-1'), 'first');

        $store->remove('msg-1');

        static::assertSame([], $store->list());
    }

    public function testSkipsARecordItCanNoLongerRead(): void
    {
        $redis = self::connect();
        $store = new RedisFailedMessageStore(self::pool(), self::codec(), new MovableClock(), $this->prefix);
        $store->store(self::envelope('msg-1'), 'readable');
        $redis->hSet($this->prefix . 'failed', 'msg-2', '{"envelope":"{}","reason":"gone","failed_at":1}');
        $redis->zAdd($this->prefix . 'failed:order', 2, 'msg-2');
        $redis->hSet($this->prefix . 'failed', 'msg-3', 'not json');
        $redis->zAdd($this->prefix . 'failed:order', 3, 'msg-3');
        $redis->zAdd($this->prefix . 'failed:order', 4, 'msg-4');
        $redis->hSet($this->prefix . 'failed', 'msg-5', '{"envelope":"{}","failed_at":5}');
        $redis->zAdd($this->prefix . 'failed:order', 5, 'msg-5');

        static::assertSame(['readable'], array_map(static fn($failed): string => $failed->reason, $store->list()));
    }

    /**
     * A dead letter list() skips is logged with its id and why (never its content), so a store that hides
     * records cannot look complete.
     */
    public function testLogsEachRecordItSkips(): void
    {
        $redis = self::connect();
        $logger = new RecordingLogger();
        $store = new RedisFailedMessageStore(
            self::pool(),
            self::codec(),
            new MovableClock(),
            $this->prefix,
            observers: new QueueObservers($logger),
        );
        $store->store(self::envelope('msg-1'), 'readable');
        $evil = (string) json_encode([
            'id' => 'msg-2',
            'type' => 'App\\Evil',
            'queue' => 'default',
            'payload' => '{"token":"s3cret"}',
            'attempts' => 3,
            'available_at' => 0,
            'trace' => [],
        ]);
        $redis->hSet(
            $this->prefix . 'failed',
            'msg-2',
            (string) json_encode([
                'envelope' => $evil,
                'reason' => 's3cret',
                'failed_at' => 1,
            ]),
        );
        $redis->zAdd($this->prefix . 'failed:order', 2, 'msg-2');
        $redis->hSet($this->prefix . 'failed', 'msg-3', 'not json');
        $redis->zAdd($this->prefix . 'failed:order', 3, 'msg-3');
        $redis->zAdd($this->prefix . 'failed:order', 4, 'msg-4');

        static::assertCount(1, $store->list());

        static::assertSame(
            ['msg-2', 'msg-3', 'msg-4'],
            array_map(static fn(array $record): mixed => $record['context']['id'] ?? null, $logger->records),
        );
        static::assertSame(['warning', 'warning', 'warning'], array_column($logger->records, 'level'));
        static::assertSame('not-allowed', $logger->records[0]['context']['reason'] ?? null);
        static::assertSame('malformed', $logger->records[1]['context']['reason'] ?? null);
        static::assertSame('missing', $logger->records[2]['context']['reason'] ?? null);
        static::assertStringNotContainsString('s3cret', (string) json_encode($logger->records));
    }

    /**
     * A dead letter is kept for the retention window, then trimmed by the next store(): the store never
     * keeps message contents forever.
     */
    public function testADeadLetterPastItsRetentionIsTrimmed(): void
    {
        $redis = self::connect();
        $clock = new MovableClock();
        $store = new RedisFailedMessageStore(
            self::pool(),
            self::codec(),
            $clock,
            $this->prefix,
            retentionSeconds: 3600,
        );
        $store->store(self::envelope('msg-1'), 'old');
        $clock->advance('+30 minutes');
        $store->store(self::envelope('msg-2'), 'recent');
        $clock->advance('+31 minutes');

        $store->store(self::envelope('msg-3'), 'new');

        static::assertSame(['recent', 'new'], array_map(static fn($failed): string => $failed->reason, $store->list()));
        static::assertFalse(
            $redis->hExists($this->prefix . 'failed', 'msg-1'),
            'The record goes with its index entry.',
        );
        static::assertFalse($redis->zScore($this->prefix . 'failed:order', 'msg-1'), 'The index entry goes too.');
        static::assertNotFalse($redis->zScore($this->prefix . 'failed:order', 'msg-2'));
        static::assertSame(RedisFailedMessageStore::DEFAULT_RETENTION_SECONDS, 1_209_600);
    }

    /**
     * The window is exclusive at its edge: a dead letter exactly as old as the retention is kept.
     */
    public function testADeadLetterExactlyAtTheRetentionIsKept(): void
    {
        $clock = new MovableClock();
        $store = new RedisFailedMessageStore(self::pool(), self::codec(), $clock, $this->prefix, retentionSeconds: 60);
        $store->store(self::envelope('msg-1'), 'edge');
        $clock->advance('+60 seconds');

        $store->store(self::envelope('msg-2'), 'now');

        static::assertSame(['edge', 'now'], array_map(static fn($failed): string => $failed->reason, $store->list()));
    }

    /**
     * A backlog is trimmed a batch per store(), so no single script holds Redis for long.
     */
    public function testABacklogIsTrimmedABatchAtATime(): void
    {
        $redis = self::connect();
        for ($i = 0; $i < (RedisFailedMessageStore::TRIM_BATCH + 5); $i++) {
            $redis->hSet($this->prefix . 'failed', 'old-' . $i, '{}');
            $redis->zAdd($this->prefix . 'failed:order', $i, 'old-' . $i);
        }

        $store = new RedisFailedMessageStore(
            self::pool(),
            self::codec(),
            new MovableClock(),
            $this->prefix,
            retentionSeconds: 60,
        );
        $store->store(self::envelope('msg-1'), 'first');
        static::assertSame(6, $redis->zCard($this->prefix . 'failed:order'), 'One batch trimmed, five old left.');

        $store->store(self::envelope('msg-2'), 'second');
        static::assertSame(2, $redis->zCard($this->prefix . 'failed:order'));
        static::assertSame(2, $redis->hLen($this->prefix . 'failed'));
    }

    public function testRefusesARetentionThatIsNotPositive(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new RedisFailedMessageStore(
            self::pool(),
            self::codec(),
            new MovableClock(),
            $this->prefix,
            retentionSeconds: 0,
        );
    }

    public function testAMessageThatCannotBeEncodedIsNotStored(): void
    {
        $store = new RedisFailedMessageStore(
            self::pool(),
            new EnvelopeCodec(new InvoiceSerializer(), []),
            new MovableClock(),
            $this->prefix,
        );
        $message = new class implements MessageInterface {};

        $this->expectException(QueueException::class);

        $store->store(new Envelope('msg-1', $message, 'default', new DateTimeImmutable()), 'reason');
    }

    /**
     * M-api-async-13: remove() deletes the record and its order entry in one script, so a stop between the two can
     * no longer leave an order entry without a record taking a slot of list()'s limit.
     */
    public function testRemoveDeletesTheRecordAndItsOrderInOneScript(): void
    {
        $redis = self::connect();
        $store = new RedisFailedMessageStore(self::pool(), self::codec(), new MovableClock(), $this->prefix);
        $store->store(self::envelope('msg-1'), 'reason');

        $before = self::evalCalls($redis);
        $store->remove('msg-1');

        static::assertSame(1, self::evalCalls($redis) - $before, 'One script, one round trip.');
        static::assertSame(0, $redis->hLen($this->prefix . 'failed'));
        static::assertSame(0, $redis->zCard($this->prefix . 'failed:order'));
    }

    public function testTransportFailuresAreQueueExceptions(): void
    {
        $unreachable = self::unreachableRedis();
        $closed = new RedisFailedMessageStore(
            new RedisPool(static fn(): Redis => $unreachable),
            self::codec(),
            new MovableClock(),
            $this->prefix,
        );
        $foreign = new RedisFailedMessageStore(
            new RedisPool(static fn(): object => new stdClass()),
            self::codec(),
            new MovableClock(),
            $this->prefix,
        );
        $unhealthy = new RedisFailedMessageStore(
            new RedisPool(static function (): never {
                throw new UnhealthyPoolException();
            }),
            self::codec(),
            new MovableClock(),
            $this->prefix,
        );

        foreach ([
            static fn() => $closed->store(self::envelope('msg-1'), 'reason'),
            $closed->list(...),
            static fn() => $closed->remove('msg-1'),
            $foreign->list(...),
            static fn() => $unhealthy->remove('msg-1'),
        ] as $operation) {
            try {
                $operation();
                static::fail('The operation must fail.');
            } catch (QueueException) {
                static::addToAssertionCount(1);
            }
        }
    }

    /**
     * S-B3-05: a raw `RedisException` from the pool while leasing is a `QueueException` for every operation.
     */
    public function testARedisExceptionRaisedWhileLeasingIsAQueueException(): void
    {
        $store = new RedisFailedMessageStore(
            new RedisPool(static function (): never {
                throw new RedisException('Connection refused');
            }),
            self::codec(),
            new MovableClock(),
            $this->prefix,
        );

        foreach ([
            static fn() => $store->store(self::envelope('msg-1'), 'reason'),
            $store->list(...),
            static fn() => $store->remove('msg-1'),
        ] as $operation) {
            try {
                $operation();
                static::fail('The operation must fail.');
            } catch (QueueException $exception) {
                static::assertInstanceOf(RedisException::class, $exception->getPrevious());
            }
        }
    }

    public function testCommandsRedisRefusesAreQueueExceptions(): void
    {
        $redis = self::connect();
        $redis->set($this->prefix . 'failed', 'not a hash');
        $redis->set($this->prefix . 'failed:order', 'not a sorted set');
        $store = new RedisFailedMessageStore(self::pool(), self::codec(), new MovableClock(), $this->prefix);

        foreach ([
            static fn() => $store->store(self::envelope('msg-1'), 'reason'),
            $store->list(...),
            static fn() => $store->remove('msg-1'),
        ] as $operation) {
            try {
                $operation();
                static::fail('A refused command must fail.');
            } catch (QueueException $exception) {
                static::assertStringStartsWith('Redis refused the command: WRONGTYPE', $exception->getMessage());
            }
        }
    }

    public function testRecordsRedisRefusesToReadAreAQueueFailure(): void
    {
        $redis = self::connect();
        $redis->zAdd($this->prefix . 'failed:order', 1, 'msg-1');
        $redis->set($this->prefix . 'failed', 'not a hash');
        $store = new RedisFailedMessageStore(self::pool(), self::codec(), new MovableClock(), $this->prefix);

        $this->expectException(QueueException::class);
        $this->expectExceptionMessage('Redis refused the command: WRONGTYPE');

        $store->list();
    }

    private static function envelope(string $id, int $attempts = 0): Envelope
    {
        return new Envelope(
            $id,
            new SendInvoice('inv-1'),
            'default',
            new DateTimeImmutable('2026-10-10T08:00:00+00:00'),
            $attempts,
            ['traceparent' => '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'],
        );
    }

    /**
     * How many EVAL calls Redis has served: an operation that writes several keys in one script adds exactly one.
     */
    private static function evalCalls(Redis $redis): int
    {
        $stats = $redis->info('commandstats');
        $line = is_array($stats) && is_string($stats['cmdstat_eval'] ?? null) ? $stats['cmdstat_eval'] : '';

        $match = [];

        return preg_match('/calls=(\d+)/', $line, $match) === 1 ? (int) $match[1] : 0;
    }
}
