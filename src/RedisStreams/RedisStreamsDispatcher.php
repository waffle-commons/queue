<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use DateTimeImmutable;
use InvalidArgumentException;
use JsonException;
use Psr\Clock\ClockInterface;
use Redis;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\MessageInterface;
use Waffle\Commons\Contracts\Queue\QueueDispatcherInterface;
use Waffle\Commons\Contracts\Serializer\Exception\SerializerExceptionInterface;
use Waffle\Commons\Contracts\Telemetry\NullTextMapPropagator;
use Waffle\Commons\Contracts\Telemetry\NullTracer;
use Waffle\Commons\Contracts\Telemetry\TextMapPropagatorInterface;
use Waffle\Commons\Contracts\Telemetry\TracerInterface;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Exception\InvalidQueueNameException;
use Waffle\Commons\Queue\Exception\QueueException;

use function bin2hex;
use function random_bytes;

/**
 * The dispatcher half of the Redis Streams driver (M-api-async-07): a message
 * due now is added to the queue's stream, a delayed one to its delayed set, with
 * the current W3C trace context in the envelope. {@see RedisStreamsQueue}
 * documents the behaviour; the consumer half is {@see RedisStreamsConsumer}.
 *
 * Stateless between calls: every dispatch leases its connection through the
 * {@see RedisLease} and releases it.
 *
 * @internal Use {@see RedisStreamsQueue}, the driver's public class.
 */
final readonly class RedisStreamsDispatcher implements QueueDispatcherInterface
{
    public function __construct(
        private RedisLease $lease,
        private EnvelopeCodec $codec,
        private ClockInterface $clock,
        private StreamOptions $options,
        private TracerInterface $tracer = new NullTracer(),
        private TextMapPropagatorInterface $propagator = new NullTextMapPropagator(),
    ) {}

    /**
     * @throws QueueException           When the message cannot be encoded or Redis refuses it.
     * @throws InvalidQueueNameException When `$queue` is empty or not a valid queue name (D-124).
     * @throws InvalidArgumentException  When the envelope refuses a value the name check has not covered.
     * @throws \Random\RandomException  When the platform CSPRNG is unavailable.
     */
    #[\Override]
    public function dispatch(
        MessageInterface $message,
        string $queue = self::DEFAULT_QUEUE,
        ?DateTimeImmutable $availableAt = null,
    ): Envelope {
        // D-124: the name is checked before the envelope is built, so an empty or non-portable name is an
        // InvalidQueueNameException (a QueueExceptionInterface), never the envelope's plain InvalidArgumentException.
        $stream = $this->options->stream($queue);
        $now = $this->clock->now();
        $envelope = new Envelope($this->newId(), $message, $queue, $availableAt ?? $now, 0, $this->traceContext());
        $json = $this->encode($envelope);

        $this->lease->run(
            /**
             * @throws QueueException           When Redis refuses the write.
             * @throws InvalidArgumentException When the queue name is not a valid one.
             */
            function (Redis $redis) use ($envelope, $queue, $stream, $now, $json): void {
                $added = $envelope->availableAt > $now
                    ? $redis->zAdd(
                        $this->options->delayed($queue),
                        EnvelopeCodec::milliseconds($envelope->availableAt),
                        $json,
                    )
                    : $redis->xAdd($stream, '*', ['envelope' => $json]);
                if ($added === false) {
                    throw QueueException::refused($redis);
                }
            },
        );

        return $envelope;
    }

    /**
     * @throws QueueException When the message cannot be encoded, or its payload is past the codec's bounds.
     */
    private function encode(Envelope $envelope): string
    {
        try {
            return $this->codec->encodeForDispatch($envelope);
        } catch (SerializerExceptionInterface|JsonException $exception) {
            throw QueueException::unencodable($envelope, $exception);
        }
    }

    /**
     * @throws \Random\RandomException When the platform CSPRNG is unavailable.
     */
    private function newId(): string
    {
        return bin2hex(random_bytes(16));
    }

    /**
     * The W3C trace context of the code that dispatches.
     *
     * @return array<string, string>
     */
    private function traceContext(): array
    {
        $context = $this->tracer->currentContext();
        if ($context === null) {
            return [];
        }

        $carrier = [];
        $this->propagator->inject($context, $carrier);

        return $carrier;
    }
}
