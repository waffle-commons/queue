<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use DateTimeImmutable;
use InvalidArgumentException;
use Psr\Clock\ClockInterface;
use Waffle\Commons\Contracts\Data\Connection\RedisConnectionPoolInterface;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\MessageInterface;
use Waffle\Commons\Contracts\Queue\QueueConsumerInterface;
use Waffle\Commons\Contracts\Queue\QueueDispatcherInterface;
use Waffle\Commons\Contracts\Telemetry\NullTextMapPropagator;
use Waffle\Commons\Contracts\Telemetry\NullTracer;
use Waffle\Commons\Contracts\Telemetry\TextMapPropagatorInterface;
use Waffle\Commons\Contracts\Telemetry\TracerInterface;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Exception\InvalidQueueNameException;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\QueueObservers;

/**
 * The reference queue driver, on Redis Streams ([QUEUE-02]).
 *
 * Each queue is a stream read through one consumer group, so every message goes
 * to one worker, and a delivery stays pending until the worker settles it.
 * `receive()` first moves the delayed messages that are due into the stream,
 * then reclaims the oldest delivery a worker left unsettled for longer than the
 * claim idle time (`XAUTOCLAIM`) — a crashed worker loses no message, and the
 * crash counts as a failed attempt — and only then reads a new entry.
 * `release()` settles a failed delivery and queues the next attempt in one Lua
 * script, so a crash in between cannot drop the message.
 *
 * Messages are encoded by the {@see EnvelopeCodec} (the serializer's JSON, never
 * `serialize()`); an entry it cannot read is set aside in the queue's
 * `:unreadable` stream instead of blocking the queue, with the reason, and is
 * logged and counted through the optional {@see QueueObservers}. The dispatcher records the
 * current W3C trace context in the envelope.
 *
 * Connections come from the contracts' Redis pool, leased per operation and
 * always released. Stateless between calls: safe in a FrankenPHP worker and in
 * `queue:work`.
 *
 * The two halves live apart (M-api-async-07): {@see RedisStreamsDispatcher}
 * dispatches, with the telemetry pair, and {@see RedisStreamsConsumer} receives
 * and settles; this class composes them over one pool.
 */
final readonly class RedisStreamsQueue implements QueueDispatcherInterface, QueueConsumerInterface
{
    private RedisStreamsDispatcher $dispatcher;

    private RedisStreamsConsumer $consumer;

    public function __construct(
        RedisConnectionPoolInterface $pool,
        EnvelopeCodec $codec,
        ClockInterface $clock,
        StreamOptions $options,
        TracerInterface $tracer = new NullTracer(),
        TextMapPropagatorInterface $propagator = new NullTextMapPropagator(),
        QueueObservers $observers = new QueueObservers(),
    ) {
        $lease = new RedisLease($pool);
        $this->dispatcher = new RedisStreamsDispatcher($lease, $codec, $clock, $options, $tracer, $propagator);
        $this->consumer = new RedisStreamsConsumer($lease, $codec, $clock, $options, $observers);
    }

    /**
     * @throws QueueException           When the message cannot be encoded or Redis refuses it.
     * @throws InvalidArgumentException When `$queue` is empty or not a valid queue name ({@see InvalidQueueNameException}).
     * @throws \Random\RandomException  When the platform CSPRNG is unavailable.
     */
    #[\Override]
    public function dispatch(
        MessageInterface $message,
        string $queue = self::DEFAULT_QUEUE,
        ?DateTimeImmutable $availableAt = null,
    ): Envelope {
        return $this->dispatcher->dispatch($message, $queue, $availableAt);
    }

    /**
     * @throws QueueException           When Redis cannot be read.
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    #[\Override]
    public function receive(string $queue, int $timeoutMs = 0): ?Envelope
    {
        return $this->consumer->receive($queue, $timeoutMs);
    }

    /**
     * @return bool True when this call settled the delivery; false when another worker had settled it already.
     *
     * @throws QueueException           When the envelope has no receipt or Redis refuses the acknowledgement.
     * @throws InvalidArgumentException When the envelope's queue name is not a valid one.
     */
    #[\Override]
    public function acknowledge(Envelope $envelope): bool
    {
        return $this->consumer->acknowledge($envelope);
    }

    /**
     * @return bool True when this call settled the delivery and queued its next attempt; false when another worker
     *              had settled it already: nothing is queued.
     *
     * @throws QueueException           When the envelope has no receipt, cannot be encoded, or Redis refuses it.
     * @throws InvalidArgumentException When the envelope's queue name is not a valid one.
     */
    #[\Override]
    public function release(Envelope $envelope, DateTimeImmutable $availableAt): bool
    {
        return $this->consumer->release($envelope, $availableAt);
    }
}
