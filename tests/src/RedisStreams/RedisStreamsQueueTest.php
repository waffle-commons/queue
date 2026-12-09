<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\RedisStreams;

use DateTimeImmutable;
use DomainException;
use PHPUnit\Framework\Attributes\CoversClass;
use Redis;
use RedisException;
use stdClass;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\Exception\QueueExceptionInterface;
use Waffle\Commons\Contracts\Telemetry\SpanContextInterface;
use Waffle\Commons\Contracts\Telemetry\TextMapPropagatorInterface;
use Waffle\Commons\Contracts\Telemetry\TracerInterface;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\QueueObservers;
use Waffle\Commons\Queue\RedisStreams\Reclaimer;
use Waffle\Commons\Queue\RedisStreams\RedisLease;
use Waffle\Commons\Queue\RedisStreams\RedisStreamsConsumer;
use Waffle\Commons\Queue\RedisStreams\RedisStreamsDispatcher;
use Waffle\Commons\Queue\RedisStreams\RedisStreamsQueue;
use Waffle\Commons\Queue\RedisStreams\StreamOptions;
use Waffle\Commons\Queue\RedisStreams\StreamReply;
use Waffle\Commons\Queue\RedisStreams\UnreadableEntries;
use WaffleTests\Commons\Queue\Fixture\FailingSetAsideRedis;
use WaffleTests\Commons\Queue\Fixture\InvoiceSerializer;
use WaffleTests\Commons\Queue\Fixture\MovableClock;
use WaffleTests\Commons\Queue\Fixture\RecordingLogger;
use WaffleTests\Commons\Queue\Fixture\RecordingMetrics;
use WaffleTests\Commons\Queue\Fixture\RedisPool;
use WaffleTests\Commons\Queue\Fixture\SendInvoice;
use WaffleTests\Commons\Queue\Fixture\UnhealthyPoolException;
use WaffleTests\Commons\Queue\RedisTestCase;

#[CoversClass(RedisStreamsQueue::class)]
#[CoversClass(RedisStreamsDispatcher::class)]
#[CoversClass(RedisStreamsConsumer::class)]
#[CoversClass(UnreadableEntries::class)]
#[CoversClass(RedisLease::class)]
#[CoversClass(Reclaimer::class)]
#[CoversClass(StreamReply::class)]
#[CoversClass(QueueException::class)]
#[CoversClass(EnvelopeCodec::class)]
#[CoversClass(QueueObservers::class)]
final class RedisStreamsQueueTest extends RedisTestCase
{
    public function testADispatchedMessageIsDeliveredOnceThenAcknowledged(): void
    {
        $pool = self::pool();
        $queue = new RedisStreamsQueue($pool, self::codec(), new MovableClock(), $this->options());

        $dispatched = $queue->dispatch(new SendInvoice('inv-1'), 'invoices');
        $received = $queue->receive('invoices');

        static::assertNotNull($received);
        static::assertSame($dispatched->id, $received->id);
        static::assertEquals(new SendInvoice('inv-1'), $received->message);
        static::assertSame(0, $received->attempts);
        static::assertNotNull($received->receipt);
        static::assertNull($queue->receive('invoices'), 'A delivery in flight is not handed out twice.');

        static::assertTrue($queue->acknowledge($received));

        static::assertNull($queue->receive('invoices'));
        static::assertSame(0, self::connect()->xLen($this->prefix . 'invoices'), 'An acknowledged entry is deleted.');
        static::assertSame($pool->acquired, $pool->released, 'Every lease is released.');
    }

    public function testAnEmptyQueueNameIsAQueueFailureBeforeAnyEnvelopeIsBuilt(): void
    {
        // D-124: a QueueExceptionInterface, never the envelope's plain InvalidArgumentException.
        $pool = self::pool();
        $queue = new RedisStreamsQueue($pool, self::codec(), new MovableClock(), $this->options());

        try {
            $queue->dispatch(new SendInvoice('inv-1'), '');
            static::fail('An empty queue name was accepted.');
        } catch (QueueExceptionInterface $refused) {
            static::assertStringStartsWith('A queue name keeps to', $refused->getMessage());
        }

        static::assertSame(0, $pool->acquired, 'No connection is leased for a name the check refuses.');
    }

    public function testMessagesDispatchedBeforeAnyWorkerAreDeliveredInOrder(): void
    {
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options());
        $first = $queue->dispatch(new SendInvoice('inv-1'));
        $second = $queue->dispatch(new SendInvoice('inv-2'));

        static::assertSame($first->id, $queue->receive('default')?->id);
        static::assertSame($second->id, $queue->receive('default', 50)?->id);
    }

    public function testADelayedMessageWaitsUntilItIsDue(): void
    {
        $clock = new MovableClock();
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options());
        $queue->dispatch(new SendInvoice('inv-1'), availableAt: $clock->now()->modify('+5 minutes'));

        static::assertNull($queue->receive('default'));

        $clock->advance('+5 minutes');
        $received = $queue->receive('default');
        static::assertNotNull($received);
        static::assertEquals(new SendInvoice('inv-1'), $received->message);
    }

    public function testAReleasedMessageComesBackLaterAsANewAttempt(): void
    {
        $clock = new MovableClock();
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options());
        $queue->dispatch(new SendInvoice('inv-1'));
        $received = $queue->receive('default');
        static::assertNotNull($received);

        static::assertTrue($queue->release($received, $clock->now()->modify('+30 seconds')));

        static::assertNull($queue->receive('default'));
        $clock->advance('+30 seconds');
        $again = $queue->receive('default');
        static::assertNotNull($again);
        static::assertSame($received->id, $again->id);
        static::assertSame(1, $again->attempts);
    }

    public function testAMessageReleasedForNowIsAvailableAtOnce(): void
    {
        $clock = new MovableClock();
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options());
        $queue->dispatch(new SendInvoice('inv-1'));
        $received = $queue->receive('default');
        static::assertNotNull($received);

        $queue->release($received, $clock->now());

        static::assertSame(1, $queue->receive('default')?->attempts);
    }

    /**
     * [QUEUE-02] acceptance: a message survives a worker crash — the delivery a
     * stopped worker left pending is reclaimed by another and processed again.
     */
    public function testAMessageSurvivesAWorkerCrash(): void
    {
        $clock = new MovableClock();
        $crashed = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-1', 1));
        $survivor = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-2', 1));
        $dispatched = $crashed->dispatch(new SendInvoice('inv-1'));
        static::assertNotNull($crashed->receive('default'));

        // worker-1 stops without settling the delivery; once it has been idle
        // longer than the claim time, worker-2 takes it over.
        usleep(5_000);
        $reclaimed = $survivor->receive('default');

        static::assertNotNull($reclaimed);
        static::assertSame($dispatched->id, $reclaimed->id);
        static::assertSame(1, $reclaimed->attempts, 'The crash counts as a failed attempt.');

        $survivor->acknowledge($reclaimed);
        usleep(5_000);
        static::assertNull($survivor->receive('default'));
    }

    /**
     * Every crash counts: a delivery reclaimed twice (its worker stopped twice) comes back with two failed
     * attempts, from Redis's own delivery counter, so a message that kills each worker reaches the limit.
     */
    public function testEachCrashCountsAsAFailedAttempt(): void
    {
        $clock = new MovableClock();
        $first = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-1', 1));
        $second = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-2', 1));
        $third = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-3', 1));
        $dispatched = $first->dispatch(new SendInvoice('inv-1'));
        static::assertSame(0, $first->receive('default')?->attempts);

        usleep(5_000);
        $reclaimed = $second->receive('default');
        static::assertSame($dispatched->id, $reclaimed?->id);
        static::assertSame(1, $reclaimed->attempts);

        usleep(5_000);
        $again = $third->receive('default');
        static::assertSame($dispatched->id, $again?->id);
        static::assertSame(2, $again->attempts, 'The second crash counts too.');
    }

    /**
     * Redis's delivery counter can be set to anything (`XCLAIM … RETRYCOUNT`): the reclaim reads it in one step,
     * capped at the codec's ceiling, and returns at once whatever it says.
     */
    public function testAForgedDeliveryCounterIsCappedAndCostsNothing(): void
    {
        $redis = self::connect();
        $clock = new MovableClock();
        $first = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-1', 1));
        $second = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-2', 1));
        $first->dispatch(new SendInvoice('inv-1'));
        $receipt = $first->receive('default')?->receipt;
        static::assertIsString($receipt);
        static::assertIsArray($redis->rawCommand(
            'XCLAIM',
            $this->prefix . 'default',
            'waffle',
            'worker-1',
            '0',
            $receipt,
            'RETRYCOUNT',
            '1000000000000',
        ));
        usleep(5_000);

        $started = hrtime(true);
        $reclaimed = $second->receive('default');
        $elapsedMs = (hrtime(true) - $started) / 1_000_000;

        static::assertSame(EnvelopeCodec::MAX_ATTEMPTS, $reclaimed?->attempts);
        static::assertLessThan(1_000, $elapsedMs, 'The count is not added one by one.');
    }

    /**
     * A delivery another worker already settled is left alone: a slow first holder that releases it after the
     * second one acknowledged it re-queues nothing, and its acknowledge is a logged no-op.
     */
    public function testSettlingADeliveryAlreadySettledElsewhereChangesNothing(): void
    {
        $redis = self::connect();
        $clock = new MovableClock();
        $logger = new RecordingLogger();
        $slow = new RedisStreamsQueue(
            self::pool(),
            self::codec(),
            $clock,
            $this->options('worker-1'),
            observers: new QueueObservers($logger),
        );
        $fast = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-2', 1));
        $slow->dispatch(new SendInvoice('inv-1'));
        $first = $slow->receive('default');
        static::assertNotNull($first);
        usleep(5_000);
        $second = $fast->receive('default');
        static::assertNotNull($second);
        static::assertTrue($fast->acknowledge($second));

        static::assertFalse($slow->release($first, $clock->now()), 'The release settled nothing.');
        static::assertFalse($slow->acknowledge($first), 'The acknowledge settled nothing.');

        static::assertSame(0, $redis->xLen($this->prefix . 'default'), 'Nothing re-queued: the message was handled.');
        static::assertSame(0, $redis->zCard($this->prefix . 'default:delayed'));
        static::assertSame(['warning', 'warning'], array_column($logger->records, 'level'));
        static::assertStringContainsString('already settled', $logger->records[0]['message'] ?? '');
    }

    public function testADelayedReleaseOfADeliveryAlreadySettledIsNotQueued(): void
    {
        $redis = self::connect();
        $clock = new MovableClock();
        $slow = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-1'));
        $fast = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-2', 1));
        $slow->dispatch(new SendInvoice('inv-1'));
        $first = $slow->receive('default');
        static::assertNotNull($first);
        usleep(5_000);
        $second = $fast->receive('default');
        static::assertNotNull($second);
        $fast->acknowledge($second);

        static::assertFalse($slow->release($first, $clock->now()->modify('+1 minute')));

        static::assertSame(0, $redis->zCard($this->prefix . 'default:delayed'), 'No delayed copy either.');
    }

    /**
     * Redis 7 scans at most COUNT x 10 pending entries per XAUTOCLAIM call. Ten
     * deliveries a live worker still holds at the head of the pending list must
     * not hide the abandoned delivery behind them.
     */
    public function testAnAbandonedDeliveryBehindTenHeldOnesIsReclaimed(): void
    {
        $clock = new MovableClock();
        $crashed = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-1'));
        $survivor = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options('worker-2', 50));
        $receipts = [];
        for ($i = 1; $i <= 11; $i++) {
            $crashed->dispatch(new SendInvoice('inv-' . $i));
            $receipts[] = $crashed->receive('default')?->receipt;
        }

        $abandoned = array_pop($receipts);
        static::assertIsString($abandoned);
        $held = array_filter($receipts, is_string(...));
        static::assertCount(10, $held);

        // The eleventh delivery goes idle; a live worker keeps the first ten fresh.
        usleep(80_000);
        $redis = self::connect();
        static::assertIsArray($redis->xClaim($this->prefix . 'default', 'waffle', 'worker-3', 0, $held, ['JUSTID']));

        $reclaimed = $survivor->receive('default');

        static::assertNotNull($reclaimed, 'The abandoned delivery is reclaimed.');
        static::assertSame($abandoned, $reclaimed->receipt);
        static::assertEquals(new SendInvoice('inv-11'), $reclaimed->message);
        static::assertSame(1, $reclaimed->attempts);
    }

    /**
     * M-api-async-13: acknowledge() settles and deletes the entry in one script, so a worker that stops between
     * the two commands can no longer leave an acknowledged entry that nothing deletes.
     */
    public function testAcknowledgeSettlesAndDeletesInOneScript(): void
    {
        $redis = self::recording();
        $queue = new RedisStreamsQueue(
            new RedisPool(static fn(): Redis => $redis),
            self::codec(),
            new MovableClock(),
            $this->options(),
        );
        $queue->dispatch(new SendInvoice('inv-1'));
        $received = $queue->receive('default');
        static::assertNotNull($received);

        $redis->forgetCalls();
        $queue->acknowledge($received);

        static::assertSame(['eval'], $redis->calls, 'One script, no separate XACK or XDEL.');
        static::assertSame(0, $redis->xLen($this->prefix . 'default'));
    }

    /**
     * M-api-async-13: setting an entry aside (copy to `:unreadable`, ack, delete) is one script, so a stop between
     * the commands can no longer leave a second copy behind after the reclaim.
     */
    public function testSettingAnEntryAsideIsOneScript(): void
    {
        $redis = self::recording();
        $queue = new RedisStreamsQueue(
            new RedisPool(static fn(): Redis => $redis),
            self::codec(),
            new MovableClock(),
            $this->options(),
        );
        $redis->xAdd($this->prefix . 'default', '*', ['envelope' => '{"type":"App\\\\Evil"}']);

        $redis->forgetCalls();
        static::assertNull($queue->receive('default'));

        // receive() promotes due delayed messages in its own script first; setting aside is the second.
        static::assertSame(['eval', 'eval'], $redis->calls, 'No separate XACK or XDEL.');
        static::assertSame(1, $redis->xLen($this->prefix . 'default:unreadable'));
        static::assertSame(0, $redis->xLen($this->prefix . 'default'));
    }

    /**
     * S-B2-02: with a signing key, an entry written straight into Redis (an allow-listed class with chosen data)
     * is set aside as tampered, never handed to a handler; a dispatched message still flows.
     */
    public function testWithASigningKeyAForgedEntryIsSetAsideAsTampered(): void
    {
        $redis = self::connect();
        $codec = new EnvelopeCodec(
            new InvoiceSerializer(),
            [SendInvoice::class],
            signingKey: bin2hex(random_bytes(32)),
        );
        $queue = new RedisStreamsQueue(self::pool(), $codec, new MovableClock(), $this->options());
        $redis->xAdd($this->prefix . 'default', '*', ['envelope' => self::codec()
            ->encodeForDispatch(
                new Envelope('msg-forged', new SendInvoice('inv-forged'), 'default', new DateTimeImmutable()),
            )]);
        $queue->dispatch(new SendInvoice('inv-1'));

        static::assertNull($queue->receive('default'), 'The forged entry is not handed out.');
        static::assertEquals(new SendInvoice('inv-1'), $queue->receive('default')?->message);
        $aside = $redis->xRange($this->prefix . 'default:unreadable', '-', '+');
        static::assertIsArray($aside);
        static::assertSame(
            ['tampered'],
            array_values(array_map(
                static fn(array $fields): ?string => is_string($fields['reason'] ?? null) ? $fields['reason'] : null,
                array_filter($aside, is_array(...)),
            )),
        );
    }

    public function testAnEntryNoHandlerAllowsIsSetAsideInsteadOfBlockingTheQueue(): void
    {
        $redis = self::connect();
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options());
        $redis->xAdd($this->prefix . 'default', '*', ['envelope' => '{"type":"App\\\\Evil"}']);
        $queue->dispatch(new SendInvoice('inv-1'));

        static::assertNull($queue->receive('default'));
        static::assertEquals(new SendInvoice('inv-1'), $queue->receive('default')?->message);
        static::assertSame(1, $redis->xLen($this->prefix . 'default:unreadable'));
    }

    /**
     * A set-aside is never silent: it is logged with the queue, the entry, the type and the reason (never the
     * payload), counted, and the reason is kept next to the entry in the `:unreadable` stream.
     */
    public function testASetAsideIsLoggedCountedAndKeepsItsReason(): void
    {
        $redis = self::connect();
        $logger = new RecordingLogger();
        $metrics = new RecordingMetrics();
        $queue = new RedisStreamsQueue(
            self::pool(),
            self::codec(),
            new MovableClock(),
            $this->options(),
            observers: new QueueObservers($logger, $metrics),
        );
        $redis->xAdd($this->prefix . 'default', '*', ['envelope' => (string) json_encode([
            'id' => 'msg-1',
            'type' => 'App\\Evil',
            'queue' => 'default',
            'payload' => '{"token":"s3cret"}',
            'attempts' => 0,
            'available_at' => 0,
            'trace' => [],
        ])]);
        $entries = $redis->xRange($this->prefix . 'default', '-', '+');
        static::assertIsArray($entries);
        $entryId = array_key_first($entries);

        static::assertNull($queue->receive('default'));

        static::assertCount(1, $logger->records);
        $record = $logger->records[0] ?? static::fail('The set-aside is logged.');
        static::assertSame('error', $record['level'], 'A class no handler allows is a wiring or a tampering error.');
        static::assertSame('default', $record['context']['queue'] ?? null);
        static::assertSame($entryId, $record['context']['entry'] ?? null);
        static::assertSame('App\\Evil', $record['context']['type'] ?? null);
        static::assertSame('not-allowed', $record['context']['reason'] ?? null);
        static::assertStringNotContainsString('s3cret', (string) json_encode($record), 'The payload is never logged.');

        static::assertSame(
            [[
                'name' => QueueObservers::UNREADABLE_METRIC,
                'value' => 1.0,
                'labels' => ['queue' => 'default', 'reason' => 'not-allowed'],
            ]],
            $metrics->increments,
        );

        $aside = $redis->xRange($this->prefix . 'default:unreadable', '-', '+');
        static::assertIsArray($aside);
        $fields = array_values($aside)[0] ?? [];
        static::assertIsArray($fields);
        static::assertSame('not-allowed', $fields['reason'] ?? null);
        static::assertSame($entryId, $fields['from'] ?? null);
    }

    public function testARefusedPayloadIsAWarningAndAnUnexpectedFailureAnError(): void
    {
        $logger = new RecordingLogger();
        $queue = new RedisStreamsQueue(
            self::pool(),
            self::codec(),
            new MovableClock(),
            $this->options(),
            observers: new QueueObservers($logger),
        );
        $queue->dispatch(new SendInvoice('crash'));
        $redis = self::connect();
        $redis->xAdd($this->prefix . 'default', '*', ['envelope' => '{oops']);

        static::assertNull($queue->receive('default'));
        static::assertNull($queue->receive('default'));

        static::assertSame(['error', 'warning'], array_column($logger->records, 'level'));
        static::assertSame('failed', $logger->records[0]['context']['reason'] ?? null);
        static::assertSame(DomainException::class, $logger->records[0]['context']['error'] ?? null);
        static::assertArrayNotHasKey(
            'detail',
            $logger->records[0]['context'],
            'An exception message may quote the payload.',
        );
        static::assertSame('malformed', $logger->records[1]['context']['reason'] ?? null);
    }

    /**
     * A set-aside Redis refuses leaves no entry content in the queue's own frames when a trace records its
     * arguments: the entry is a `#[\SensitiveParameter]` of setAside(). (phpredis's own internal frame, in the
     * previous exception of a transport failure, is outside the queue's reach.)
     */
    public function testARefusedSetAsideLeavesNoEntryInTheQueuesFrames(): void
    {
        $redis = self::connect();
        $redis->set($this->prefix . 'default:unreadable', 'not a stream');
        $redis->xAdd($this->prefix . 'default', '*', ['envelope' => '{"type":"App\\\\Evil","payload":"n33dle-entry"}']);
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options());
        $previous = ini_set('zend.exception_ignore_args', '0');

        try {
            $queue->receive('default');
            static::fail('The set-aside was accepted.');
        } catch (QueueException $exception) {
            $frames = [];
            foreach ($exception->getTrace() as $frame) {
                $class = $frame['class'] ?? null;
                if (!is_string($class) || !str_starts_with($class, 'Waffle\\Commons\\Queue\\')) {
                    continue;
                }

                if (str_contains(
                    var_export(array_filter($frame['args'] ?? [], is_string(...)), true),
                    'n33dle-entry',
                )) {
                    $frames[] = $class;
                }
            }

            static::assertSame([], $frames);
        } finally {
            if (is_string($previous)) {
                ini_set('zend.exception_ignore_args', $previous);
            }
        }
    }

    /**
     * The `:unreadable` stream keeps the most recent set-asides only: it never grows without bound.
     */
    public function testTheUnreadableStreamIsCapped(): void
    {
        $redis = self::connect();
        $options = new StreamOptions('worker-1', $this->prefix, unreadableMaxLength: 2);
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $options);
        for ($i = 1; $i <= 5; $i++) {
            $redis->xAdd($this->prefix . 'default', '*', ['envelope' => '{oops-' . $i]);
            static::assertNull($queue->receive('default'));
        }

        static::assertSame(2, $redis->xLen($this->prefix . 'default:unreadable'));
        $kept = $redis->xRange($this->prefix . 'default:unreadable', '-', '+');
        static::assertIsArray($kept);
        static::assertSame(
            ['{oops-4', '{oops-5'],
            array_values(array_map(
                static fn(array $fields): ?string => is_string($fields['entry'] ?? null) ? $fields['entry'] : null,
                array_filter($kept, is_array(...)),
            )),
        );
    }

    /**
     * A transport failure while setting an entry aside is a queue failure that does not chain the transport's
     * exception, whose internal frame would hold the entry.
     */
    public function testATransportFailureWhileSettingAsideKeepsNoEntry(): void
    {
        $host = getenv('WAFFLE_TEST_REDIS_HOST');
        $redis = new FailingSetAsideRedis();
        $redis->connect(is_string($host) && $host !== '' ? $host : 'waffle-redis', 6379, 1.5);
        self::connect()->xAdd($this->prefix . 'default', '*', ['envelope' => '{oops']);
        $queue = new RedisStreamsQueue(
            new RedisPool(static fn(): Redis => $redis),
            self::codec(),
            new MovableClock(),
            $this->options(),
        );

        try {
            $queue->receive('default');
            static::fail('The set-aside did not fail.');
        } catch (QueueException $exception) {
            static::assertStringStartsWith(
                'The queue transport failed while setting an entry aside',
                $exception->getMessage(),
            );
            static::assertNull($exception->getPrevious());
        }
    }

    /**
     * An envelope that names another queue than the stream it was read from is set aside, never handed out:
     * settling it would touch the other queue's keys, and an invalid name would stop the worker on it again
     * and again.
     */
    public function testAnEnvelopeNamingAnotherQueueIsSetAside(): void
    {
        $redis = self::connect();
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options());
        foreach (['other', 'mail:delayed'] as $named) {
            $redis->xAdd($this->prefix . 'default', '*', ['envelope' => (string) json_encode([
                'id' => 'msg-' . $named,
                'type' => SendInvoice::class,
                'queue' => $named,
                'payload' => '{"invoiceId":"inv-1"}',
                'attempts' => 0,
                'available_at' => 0,
                'trace' => [],
            ])]);
        }

        static::assertNull($queue->receive('default'));
        static::assertNull($queue->receive('default'));

        static::assertSame(2, $redis->xLen($this->prefix . 'default:unreadable'));
        static::assertSame(0, $redis->xLen($this->prefix . 'default'));
    }

    /**
     * An entry without an envelope field is set aside with its raw fields and settled, like any entry the codec
     * cannot read: it never stays pending, to be reclaimed and dropped at every claim idle period.
     */
    public function testAnEntryWithoutAnEnvelopeFieldIsSetAsideAndSettled(): void
    {
        $redis = self::connect();
        $logger = new RecordingLogger();
        $queue = new RedisStreamsQueue(
            self::pool(),
            self::codec(),
            new MovableClock(),
            $this->options(),
            observers: new QueueObservers($logger),
        );
        $redis->xAdd($this->prefix . 'default', '*', ['other' => 'field']);
        $redis->xAdd($this->prefix . 'default', '*', ['envelope' => '']);
        $queue->dispatch(new SendInvoice('inv-1'));

        static::assertNull($queue->receive('default'));
        static::assertNull($queue->receive('default'));
        static::assertEquals(new SendInvoice('inv-1'), $queue->receive('default')?->message, 'The queue moves on.');

        static::assertSame(2, $redis->xLen($this->prefix . 'default:unreadable'));
        $aside = $redis->xRange($this->prefix . 'default:unreadable', '-', '+');
        static::assertIsArray($aside);
        $first = array_values($aside)[0] ?? [];
        static::assertIsArray($first);
        static::assertSame('{"other":"field"}', $first['entry'] ?? null);
        static::assertSame('malformed', $first['reason'] ?? null);
        $pending = $redis->xPending($this->prefix . 'default', 'waffle');
        static::assertIsArray($pending);
        static::assertSame(1, $pending[0] ?? null, 'Only the message handed out is pending.');
        static::assertSame(
            ['malformed', 'malformed'],
            array_map(static fn(array $record): ?string => is_string($record['context']['reason'] ?? null)
                ? $record['context']['reason']
                : null, $logger->records),
        );
    }

    public function testAnEntryWithInvalidUtf8KeepsItsRawFieldsWhenSetAside(): void
    {
        $redis = self::connect();
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options());
        $redis->xAdd($this->prefix . 'default', '*', ['other' => "bad\xFFbytes"]);

        static::assertNull($queue->receive('default'));

        $aside = $redis->xRange($this->prefix . 'default:unreadable', '-', '+');
        static::assertIsArray($aside);
        $first = array_values($aside)[0] ?? [];
        static::assertIsArray($first);
        static::assertSame("{\"other\":\"bad\u{FFFD}bytes\"}", $first['entry'] ?? null, 'Substituted, not lost.');
    }

    /**
     * An entry without an envelope field that a stopped worker left pending is reclaimed and set aside too.
     */
    public function testAReclaimedEntryWithoutAnEnvelopeFieldIsSetAside(): void
    {
        $redis = self::connect();
        $redis->xGroup('CREATE', $this->prefix . 'default', 'waffle', '0', true);
        $redis->xAdd($this->prefix . 'default', '*', ['other' => 'field']);
        $redis->xReadGroup('waffle', 'worker-gone', [$this->prefix . 'default' => '>'], 1);
        usleep(5_000);
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options('worker-1', 1));

        static::assertNull($queue->receive('default'));

        static::assertSame(1, $redis->xLen($this->prefix . 'default:unreadable'));
        $pending = $redis->xPending($this->prefix . 'default', 'waffle');
        static::assertIsArray($pending);
        static::assertSame(0, $pending[0] ?? null, 'Nothing stays pending.');
    }

    public function testTheDispatcherRecordsTheCurrentTraceContext(): void
    {
        $context = $this->createStub(SpanContextInterface::class);
        $tracer = $this->createStub(TracerInterface::class);
        $tracer->method('currentContext')->willReturn($context);
        $propagator = new class implements TextMapPropagatorInterface {
            #[\Override]
            public function inject(SpanContextInterface $context, array &$carrier): void
            {
                $carrier['traceparent'] = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
            }

            #[\Override]
            public function extract(array $carrier): ?SpanContextInterface
            {
                return null;
            }
        };
        $queue = new RedisStreamsQueue(
            self::pool(),
            self::codec(),
            new MovableClock(),
            $this->options(),
            $tracer,
            $propagator,
        );

        $queue->dispatch(new SendInvoice('inv-1'));

        static::assertSame(
            ['traceparent' => '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'],
            $queue->receive('default')?->traceContext,
        );
    }

    public function testSettlingAnEnvelopeThatWasNeverReceivedFails(): void
    {
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options());
        $envelope = new Envelope('msg-1', new SendInvoice('inv-1'), 'default', new DateTimeImmutable());

        try {
            $queue->acknowledge($envelope);
            static::fail('An envelope without a receipt cannot be acknowledged.');
        } catch (QueueException $exception) {
            static::assertStringContainsString('has no receipt', $exception->getMessage());
        }

        $this->expectException(QueueException::class);
        $queue->release($envelope, new DateTimeImmutable());
    }

    public function testAMessageTooLargeForTheConsumerIsNotDispatched(): void
    {
        $codec = new EnvelopeCodec(new InvoiceSerializer(), [SendInvoice::class], maxPayloadBytes: 21);
        $queue = new RedisStreamsQueue(self::pool(), $codec, new MovableClock(), $this->options());

        try {
            $queue->dispatch(new SendInvoice('inv-42'));
            static::fail('The message was dispatched.');
        } catch (QueueException $exception) {
            static::assertStringContainsString('longer than 21 bytes', $exception->getMessage());
        }

        static::assertSame(0, self::connect()->xLen($this->prefix . 'default'), 'Nothing reaches the stream.');
    }

    /**
     * A message dispatched under one bound and retried by a worker whose codec is tighter (a message that
     * grew when rebuilt, or limits that changed) is released, not refused: the worker carries on.
     */
    public function testARetryIsNotBoundedLikeADispatch(): void
    {
        $clock = new MovableClock();
        $producer = new RedisStreamsQueue(self::pool(), self::codec(), $clock, $this->options());
        $tight = new EnvelopeCodec(new InvoiceSerializer(), [SendInvoice::class], maxPayloadBytes: 21);
        $worker = new RedisStreamsQueue(self::pool(), $tight, $clock, $this->options());
        $producer->dispatch(new SendInvoice('inv-42'));
        $received = $worker->receive('default');
        static::assertNotNull($received);

        $worker->release($received, $clock->now());

        static::assertSame(1, $worker->receive('default')?->attempts);
    }

    public function testAMessageTheSerializerRefusesIsNotDispatched(): void
    {
        $queue = new RedisStreamsQueue(
            self::pool(),
            new EnvelopeCodec(new \WaffleTests\Commons\Queue\Fixture\InvoiceSerializer(), []),
            new MovableClock(),
            $this->options(),
        );
        $message = new class implements \Waffle\Commons\Contracts\Queue\MessageInterface {};

        $this->expectException(QueueException::class);
        $this->expectExceptionMessage('cannot be encoded');

        $queue->dispatch($message);
    }

    public function testAPoolThatHandsOutAnotherClientIsRefused(): void
    {
        $pool = new RedisPool(static fn(): object => new stdClass());
        $queue = new RedisStreamsQueue($pool, self::codec(), new MovableClock(), $this->options());

        try {
            $queue->receive('default');
            static::fail('Only an ext-redis client is accepted.');
        } catch (QueueException $exception) {
            static::assertSame(
                'The Redis pool hands out a "stdClass", not an ext-redis client.',
                $exception->getMessage(),
            );
        }

        static::assertSame(1, $pool->released, 'The lease is released all the same.');
    }

    public function testAPoolWithoutAHealthyConnectionIsATransportFailure(): void
    {
        $pool = new RedisPool(static function (): never {
            throw new UnhealthyPoolException();
        });
        $queue = new RedisStreamsQueue($pool, self::codec(), new MovableClock(), $this->options());

        $this->expectException(QueueException::class);
        $this->expectExceptionMessage('The queue transport failed: No healthy client.');

        $queue->dispatch(new SendInvoice('inv-1'));
    }

    /**
     * S-B3-05: the pool's client factory (connect) and its lease ping can raise a raw `RedisException`; every
     * operation reports it as the `QueueExceptionInterface` the contracts declare, never as the raw one.
     */
    public function testARedisExceptionRaisedWhileLeasingIsATransportFailure(): void
    {
        $queue = new RedisStreamsQueue(
            new RedisPool(static function (): never {
                throw new RedisException('Connection refused');
            }),
            self::codec(),
            new MovableClock(),
            $this->options(),
        );
        $envelope = new Envelope('msg-1', new SendInvoice('inv-1'), 'default', new DateTimeImmutable(), receipt: '0-1');

        foreach ([
            static fn() => $queue->dispatch(new SendInvoice('inv-1')),
            static fn() => $queue->receive('default'),
            static fn() => $queue->acknowledge($envelope),
            static fn() => $queue->release($envelope, new DateTimeImmutable()),
        ] as $operation) {
            try {
                $operation();
                static::fail('The operation must fail.');
            } catch (QueueException $exception) {
                static::assertSame('The queue transport failed: Connection refused', $exception->getMessage());
                static::assertInstanceOf(RedisException::class, $exception->getPrevious());
            }
        }
    }

    public function testARedisThatIsUnreachableIsATransportFailure(): void
    {
        $unreachable = self::unreachableRedis();
        $queue = new RedisStreamsQueue(
            new RedisPool(static fn(): Redis => $unreachable),
            self::codec(),
            new MovableClock(),
            $this->options(),
        );
        $envelope = new Envelope('msg-1', new SendInvoice('inv-1'), 'default', new DateTimeImmutable(), receipt: '0-1');

        foreach ([
            static fn() => $queue->dispatch(new SendInvoice('inv-1')),
            static fn() => $queue->receive('default'),
            static fn() => $queue->acknowledge($envelope),
            static fn() => $queue->release($envelope, new DateTimeImmutable()),
        ] as $operation) {
            try {
                $operation();
                static::fail('An unreachable Redis must fail.');
            } catch (QueueException $exception) {
                static::assertStringStartsWith('The queue transport failed: ', $exception->getMessage());
            }
        }
    }

    public function testACommandRedisRefusesIsAQueueFailure(): void
    {
        // phpredis reports a server error as a `false` reply, not an exception:
        // a key of the wrong type makes every command refuse.
        $redis = self::connect();
        $redis->set($this->prefix . 'default', 'not a stream');
        $redis->set($this->prefix . 'default:delayed', 'not a sorted set');
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options());
        $envelope = new Envelope('msg-1', new SendInvoice('inv-1'), 'default', new DateTimeImmutable(), receipt: '0-1');

        foreach ([
            static fn() => $queue->dispatch(new SendInvoice('inv-1')),
            static fn() => $queue->dispatch(new SendInvoice('inv-1'), availableAt: new DateTimeImmutable('+1 hour')),
            static fn() => $queue->receive('default'),
            static fn() => $queue->acknowledge($envelope),
            static fn() => $queue->release($envelope, new DateTimeImmutable()),
        ] as $operation) {
            try {
                $operation();
                static::fail('A refused command must fail.');
            } catch (QueueException $exception) {
                static::assertStringStartsWith('Redis refused the command: WRONGTYPE', $exception->getMessage());
            }
        }
    }

    public function testAClaimRedisRefusesIsAQueueFailure(): void
    {
        $redis = self::connect();
        $redis->set($this->prefix . 'other', 'not a stream');
        $queue = new RedisStreamsQueue(self::pool(), self::codec(), new MovableClock(), $this->options());

        $this->expectException(QueueException::class);
        $this->expectExceptionMessage('Redis refused the command: WRONGTYPE');

        $queue->receive('other');
    }
}
