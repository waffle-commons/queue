<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue;

use Closure;
use DateTimeImmutable;
use JsonException;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use Redis;
use Throwable;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Envelope\EnvelopeSigner;
use Waffle\Commons\Queue\Envelope\JsonEncoder;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\RedisStreams\RedisFailedMessageStore;
use Waffle\Commons\Queue\RedisStreams\RedisLease;
use Waffle\Commons\Queue\RedisStreams\RedisStreamsQueue;
use WaffleTests\Commons\Queue\Fixture\InvoiceSerializer;
use WaffleTests\Commons\Queue\Fixture\MovableClock;
use WaffleTests\Commons\Queue\Fixture\RedisPool;
use WaffleTests\Commons\Queue\Fixture\SendInvoice;
use WaffleTests\Commons\Queue\Fixture\ThrowingSerializer;
use WaffleTests\Commons\Queue\Fixture\TraceArguments;

/**
 * A payload can carry a secret: whatever fails, no trace that records its arguments shows it.
 */
#[CoversClass(EnvelopeCodec::class)]
#[CoversClass(EnvelopeSigner::class)]
#[CoversClass(JsonEncoder::class)]
#[CoversClass(QueueException::class)]
#[CoversClass(RedisFailedMessageStore::class)]
#[CoversClass(RedisLease::class)]
#[RequiresPhpExtension('redis')]
final class SensitivePayloadTest extends RedisTestCase
{
    /** A value no fixture holds, so any trace that shows it took it from the payload. */
    private const string NEEDLE = 'n33dle-do-not-trace';

    private const string SIGNING_KEY = '4f1c9a7be2d85036c1f7a98e3b60d2547a8c1e9f0b3d6254e7c8a9f1b2d3e405';

    /**
     * @return iterable<string, array{Closure(RedisStreamsQueue, RedisFailedMessageStore): (Envelope|bool|null)}>
     */
    public static function writes(): iterable
    {
        $held = new Envelope('msg-1', new SendInvoice(self::NEEDLE), 'default', new DateTimeImmutable(), 0, [], '1-1');

        yield 'a dispatch' => [
            static fn(RedisStreamsQueue $queue): Envelope => $queue->dispatch($held->message),
        ];
        yield 'a delayed dispatch' => [
            static fn(RedisStreamsQueue $queue): Envelope => $queue->dispatch(
                $held->message,
                availableAt: new DateTimeImmutable('+1 day'),
            ),
        ];
        yield 'a release' => [
            static fn(RedisStreamsQueue $queue): bool => $queue->release($held, new DateTimeImmutable()),
        ];
        yield 'a dead letter' => [
            static function (RedisStreamsQueue $queue, RedisFailedMessageStore $store) use ($held): null {
                $store->store($held, 'RuntimeException: it failed');

                return null;
            },
        ];
    }

    /**
     * @param Closure(RedisStreamsQueue, RedisFailedMessageStore): (Envelope|bool|null) $write
     */
    #[DataProvider('writes')]
    public function testAWriteRedisDropsKeepsNoPayload(Closure $write): void
    {
        $dropped = self::unreachableRedis();
        $pool = new RedisPool(static fn(): Redis => $dropped);
        $queue = new RedisStreamsQueue($pool, self::codec(), new MovableClock(), $this->options());
        $store = new RedisFailedMessageStore($pool, self::codec(), new MovableClock(), $this->prefix);

        $failure = self::failureOf(static fn(): Envelope|bool|null => $write($queue, $store));

        static::assertInstanceOf(QueueException::class, $failure);
        static::assertStringStartsWith('The queue transport failed: ', $failure->getMessage());
        static::assertSame([], TraceArguments::holding($failure, self::NEEDLE));
    }

    /**
     * An envelope that is not valid UTF-8 (a trace context comes from the caller) fails to encode, signed or not.
     */
    public function testAnEnvelopeThatCannotBeEncodedKeepsNoPayload(): void
    {
        $envelope = new Envelope('msg-1', new SendInvoice(self::NEEDLE), 'default', new DateTimeImmutable(), 0, [
            'tracestate' => "\xB1",
        ]);

        foreach ([null, self::SIGNING_KEY] as $key) {
            $codec = new EnvelopeCodec(new InvoiceSerializer(), [SendInvoice::class], signingKey: $key);
            $store = new RedisFailedMessageStore(self::pool(), $codec, new MovableClock(), $this->prefix);

            $encoding = self::failureOf(static fn(): string => $codec->encode($envelope));
            static::assertInstanceOf(JsonException::class, $encoding);
            static::assertSame('Malformed UTF-8 characters, possibly incorrectly encoded', $encoding->getMessage());
            static::assertSame([], TraceArguments::holding($encoding, self::NEEDLE));

            $storing = self::failureOf(static function () use ($store, $envelope): null {
                $store->store($envelope, 'RuntimeException: it failed');

                return null;
            });
            static::assertInstanceOf(QueueException::class, $storing);
            static::assertInstanceOf(JsonException::class, $storing->getPrevious());
            static::assertSame([], TraceArguments::holding($storing, self::NEEDLE));
        }
    }

    public function testAPayloadThatCannotBeRebuiltStaysOutOfTheTrace(): void
    {
        $envelope = new Envelope('msg-1', new SendInvoice(self::NEEDLE), 'default', new DateTimeImmutable());
        $serializer = new ThrowingSerializer();
        $codec = new EnvelopeCodec($serializer, [SendInvoice::class], signingKey: self::SIGNING_KEY);
        $store = new RedisFailedMessageStore(self::pool(), $codec, new MovableClock(), $this->prefix);

        $failure = self::failureOf(static function () use ($codec, $envelope, $serializer): null {
            static::assertNull($codec->decode($codec->encode($envelope)));

            throw $serializer->thrown ?? new JsonException('The payload was never rebuilt.');
        });
        static::assertSame('The invoice numbering service is down.', $failure?->getMessage());
        static::assertSame([], TraceArguments::holding($failure, self::NEEDLE));

        $listing = self::failureOf(static function () use ($store, $envelope, $serializer): null {
            $store->store($envelope, 'RuntimeException: it failed');
            static::assertSame([], $store->list());

            throw $serializer->thrown ?? new JsonException('The record was never rebuilt.');
        });
        static::assertNotSame($failure, $listing);
        static::assertSame('The invoice numbering service is down.', $listing?->getMessage());
        static::assertSame([], TraceArguments::holding($listing, self::NEEDLE));
    }

    /**
     * What `$work` throws while traces record their arguments, or null when it throws nothing.
     *
     * @param Closure(): (Envelope|string|bool|null) $work
     */
    private static function failureOf(Closure $work): ?Throwable
    {
        $previous = ini_set('zend.exception_ignore_args', '0');

        try {
            $work();
        } catch (Throwable $failure) {
            return $failure;
        } finally {
            if (is_string($previous)) {
                ini_set('zend.exception_ignore_args', $previous);
            }
        }

        return null;
    }
}
