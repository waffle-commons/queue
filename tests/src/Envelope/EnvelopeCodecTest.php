<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Envelope;

use DateTimeImmutable;
use DomainException;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Queue\Envelope\Enum\UnreadableReason;
use Waffle\Commons\Queue\Envelope\EnvelopeCodec;
use Waffle\Commons\Queue\Envelope\EnvelopeSigner;
use Waffle\Commons\Queue\Envelope\Unreadable;
use Waffle\Commons\Queue\Exception\QueueException;
use WaffleTests\Commons\Queue\AbstractTestCase as TestCase;
use WaffleTests\Commons\Queue\Fixture\InvoiceSerializer;
use WaffleTests\Commons\Queue\Fixture\SendInvoice;

#[CoversClass(EnvelopeCodec::class)]
#[CoversClass(EnvelopeSigner::class)]
#[CoversClass(Unreadable::class)]
final class EnvelopeCodecTest extends TestCase
{
    public function testAnEnvelopeSurvivesTheRoundTrip(): void
    {
        $codec = self::codec();
        $envelope = new Envelope(
            'msg-1',
            new SendInvoice('inv-42'),
            'invoices',
            new DateTimeImmutable('2026-10-10T09:00:00.250+00:00'),
            2,
            ['traceparent' => '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'],
            'receipt-ignored',
        );

        $decoded = $codec->decode($codec->encode($envelope));

        static::assertNotNull($decoded);
        static::assertSame('msg-1', $decoded->id);
        static::assertEquals(new SendInvoice('inv-42'), $decoded->message);
        static::assertSame('invoices', $decoded->queue);
        static::assertSame('2026-10-10T09:00:00.250+00:00', $decoded->availableAt->format('Y-m-d\\TH:i:s.vP'));
        static::assertSame(2, $decoded->attempts);
        static::assertSame($envelope->traceContext, $decoded->traceContext);
        static::assertNull($decoded->receipt, 'A receipt belongs to one delivery and is never stored.');
    }

    public function testWritesTheMessageAsTheSerializersJsonAndNoTraceAsAnObject(): void
    {
        $json = self::codec()
            ->encode(new Envelope('msg-1', new SendInvoice('inv-42'), 'default', new DateTimeImmutable('@0')));

        static::assertSame(
            '{"id":"msg-1","type":"WaffleTests\\\\Commons\\\\Queue\\\\Fixture\\\\SendInvoice","queue":"default",'
            . '"payload":"{\\"invoiceId\\":\\"inv-42\\"}","attempts":0,"available_at":0,"trace":{}}',
            $json,
        );
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function unreadableEntries(): iterable
    {
        $valid = [
            'id' => 'msg-1',
            'type' => SendInvoice::class,
            'queue' => 'default',
            'payload' => '{"invoiceId":"inv-42"}',
            'attempts' => 0,
            'available_at' => 0,
            'trace' => [],
        ];

        yield 'not JSON' => ['{oops'];
        yield 'not an object' => ['42'];
        yield 'no id' => [self::json([...$valid, 'id' => ''])];
        yield 'a class no handler handles' => [self::json([...$valid, 'type' => 'App\\Evil'])];
        yield 'a payload the message refuses' => [self::json([...$valid, 'payload' => '{"invoiceId":""}'])];
        yield 'a payload the message fails on unexpectedly' => [self::json([
            ...$valid,
            'payload' => '{"invoiceId":"crash"}',
        ])];
        yield 'mistyped attempts' => [self::json([...$valid, 'attempts' => '2'])];
        yield 'negative attempts' => [self::json([...$valid, 'attempts' => -1])];
        yield 'a trace that is not a map of strings' => [self::json([...$valid, 'trace' => ['traceparent' => 7]])];
        yield 'no trace' => [self::json(array_diff_key($valid, ['trace' => true]))];
    }

    #[DataProvider('unreadableEntries')]
    public function testAnEntryItCannotTrustReadsAsNothing(string $json): void
    {
        static::assertNull(self::codec()->decode($json));
        static::assertInstanceOf(Unreadable::class, self::codec()->read($json));
    }

    /**
     * @return iterable<string, array{string, UnreadableReason, string|null, string|null, string|null}>
     */
    public static function reasons(): iterable
    {
        $valid = [
            'id' => 'msg-1',
            'type' => SendInvoice::class,
            'queue' => 'default',
            'payload' => '{"invoiceId":"inv-42"}',
            'attempts' => 0,
            'available_at' => 0,
            'trace' => [],
        ];

        yield 'not JSON' => ['{oops', UnreadableReason::Malformed, null, null, null];
        yield 'a missing field' => [
            self::json([...$valid, 'id' => '']),
            UnreadableReason::Malformed,
            SendInvoice::class,
            null,
            null,
        ];
        yield 'negative attempts' => [
            self::json([...$valid, 'attempts' => -1]),
            UnreadableReason::Malformed,
            SendInvoice::class,
            null,
            null,
        ];
        yield 'a class no handler handles' => [
            self::json([...$valid, 'type' => 'App\\Evil']),
            UnreadableReason::NotAllowed,
            'App\\Evil',
            null,
            null,
        ];
        yield 'a payload the message refuses' => [
            self::json([...$valid, 'payload' => '{"invoiceId":""}']),
            UnreadableReason::Rejected,
            SendInvoice::class,
            null,
            null,
        ];
        yield 'a payload that is not JSON' => [
            self::json([...$valid, 'payload' => '{oops']),
            UnreadableReason::Malformed,
            SendInvoice::class,
            null,
            null,
        ];
        yield 'a forged type is not reported: a line break' => [
            self::json([...$valid, 'type' => "App\\Evil\ninjected"]),
            UnreadableReason::NotAllowed,
            null,
            null,
            null,
        ];
        yield 'a forged type is not reported: a bidirectional override' => [
            self::json([...$valid, 'type' => "App\\\u{202E}Evil"]),
            UnreadableReason::NotAllowed,
            null,
            null,
            null,
        ];
        yield 'a forged type is not reported: too long' => [
            self::json([...$valid, 'type' => 'App\\' . str_repeat('A', 300)]),
            UnreadableReason::NotAllowed,
            null,
            null,
            null,
        ];
        yield 'attempts past the ceiling' => [
            self::json([...$valid, 'attempts' => EnvelopeCodec::MAX_ATTEMPTS + 1]),
            UnreadableReason::Malformed,
            SendInvoice::class,
            null,
            null,
        ];
        yield 'attempts at PHP_INT_MAX' => [
            self::json([...$valid, 'attempts' => PHP_INT_MAX]),
            UnreadableReason::Malformed,
            SendInvoice::class,
            null,
            null,
        ];
        yield 'an id with a control character' => [
            self::json([...$valid, 'id' => "msg\n1"]),
            UnreadableReason::Malformed,
            SendInvoice::class,
            null,
            null,
        ];
        yield 'an id too long' => [
            self::json([...$valid, 'id' => str_repeat('a', 65)]),
            UnreadableReason::Malformed,
            SendInvoice::class,
            null,
            null,
        ];
        yield 'a payload the message fails on unexpectedly' => [
            self::json([...$valid, 'payload' => '{"invoiceId":"crash"}']),
            UnreadableReason::Failed,
            SendInvoice::class,
            DomainException::class,
            'The invoice numbering service is down.',
        ];
    }

    /**
     * The codec says why it refused an entry, never with the payload: only an unexpected failure (a wiring
     * error, an engine error) keeps its message, which the code wrote, not the payload.
     */
    #[DataProvider('reasons')]
    public function testSaysWhyItRefusedAnEntry(
        string $json,
        UnreadableReason $reason,
        ?string $type,
        ?string $error,
        ?string $detail,
    ): void {
        $unreadable = self::codec()->read($json);

        static::assertInstanceOf(Unreadable::class, $unreadable);
        static::assertSame($reason, $unreadable->reason);
        static::assertSame($type, $unreadable->type);
        static::assertSame($error, $unreadable->error);
        static::assertSame($detail, $unreadable->detail);
    }

    public function testReadsAnEnvelopeItTrusts(): void
    {
        $codec = self::codec();
        $read = $codec->read($codec->encode(
            new Envelope('msg-1', new SendInvoice('inv-42'), 'default', new DateTimeImmutable('@0')),
        ));

        static::assertInstanceOf(Envelope::class, $read);
        static::assertSame('msg-1', $read->id);
    }

    /**
     * A payload the consumer's serializer would refuse (longer than its byte limit or nested deeper than its
     * depth limit) is refused at encode, so the producer gets the error instead of a set-aside later.
     *
     * @return iterable<string, array{EnvelopeCodec, string}>
     */
    public static function boundsAPayloadExceeds(): iterable
    {
        // `{"invoiceId":"inv-42"}` is 22 bytes and nests 2 deep.
        yield 'longer than the byte limit' => [
            new EnvelopeCodec(new InvoiceSerializer(), [SendInvoice::class], maxPayloadBytes: 21),
            'longer than 21 bytes',
        ];
        yield 'deeper than the depth limit' => [
            new EnvelopeCodec(new InvoiceSerializer(), [SendInvoice::class], maxPayloadDepth: 1),
            'nested deeper than 1',
        ];
    }

    #[DataProvider('boundsAPayloadExceeds')]
    public function testRefusesAtEncodeAPayloadTheConsumerWouldRefuse(EnvelopeCodec $codec, string $reason): void
    {
        $envelope = new Envelope('msg-1', new SendInvoice('inv-42'), 'default', new DateTimeImmutable('@0'));

        try {
            $codec->encodeForDispatch($envelope);
            static::fail('The payload was accepted.');
        } catch (QueueException $exception) {
            static::assertStringContainsString('msg-1', $exception->getMessage());
            static::assertStringContainsString($reason, $exception->getMessage());
        }
    }

    public function testAPayloadAtTheLimitsIsAccepted(): void
    {
        $codec = new EnvelopeCodec(
            new InvoiceSerializer(),
            [SendInvoice::class],
            maxPayloadBytes: 22,
            maxPayloadDepth: 2,
        );

        static::assertNotSame(
            '',
            $codec->encodeForDispatch(
                new Envelope('msg-1', new SendInvoice('inv-42'), 'default', new DateTimeImmutable('@0')),
            ),
        );
        static::assertSame(EnvelopeCodec::DEFAULT_MAX_PAYLOAD_BYTES, 1_048_576);
        static::assertSame(EnvelopeCodec::DEFAULT_MAX_PAYLOAD_DEPTH, 64);
    }

    /**
     * Re-encoding a message already received is unbounded: a retry or a dead letter of a message that grew
     * when rebuilt must not throw, or the delivery would stay pending and stop the worker on it again.
     */
    #[DataProvider('boundsAPayloadExceeds')]
    public function testReEncodingAReceivedMessageIsUnbounded(EnvelopeCodec $codec, string $reason): void
    {
        static::assertNotSame('', $reason, 'The bound this codec would apply at dispatch.');
        $envelope = new Envelope('msg-1', new SendInvoice('inv-42'), 'default', new DateTimeImmutable('@0'));

        static::assertEquals(new SendInvoice('inv-42'), $codec->decode($codec->encode($envelope))?->message);
    }

    public function testRefusesALimitThatIsNotPositive(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new EnvelopeCodec(new InvoiceSerializer(), [SendInvoice::class], maxPayloadDepth: 0);
    }

    public function testReadsAnEnvelopeAtTheCeilingAndAHexId(): void
    {
        $codec = self::codec();
        $json = self::json([
            'id' => bin2hex(random_bytes(16)),
            'type' => SendInvoice::class,
            'queue' => 'default',
            'payload' => '{"invoiceId":"inv-42"}',
            'attempts' => EnvelopeCodec::MAX_ATTEMPTS,
            'available_at' => 0,
            'trace' => [],
        ]);

        static::assertSame(EnvelopeCodec::MAX_ATTEMPTS, $codec->decode($json)?->attempts);
    }

    public function testCountsInstantsInMillisecondsSinceTheEpoch(): void
    {
        $instant = new DateTimeImmutable('2026-10-10T09:00:00.250+00:00');

        static::assertSame(1_791_622_800_250, EnvelopeCodec::milliseconds($instant));
        static::assertEquals($instant, EnvelopeCodec::instant(1_791_622_800_250));
    }

    /**
     * @return iterable<string, array{int}>
     */
    public static function millisecondsAroundTheEpoch(): iterable
    {
        foreach ([-1_500, -1_000, -999, -500, -1, 0, 1, 500, 999, 1_000, 1_500] as $milliseconds) {
            yield (string) $milliseconds => [$milliseconds];
        }
    }

    /**
     * M-api-async-05: milliseconds() inverts instant() on both sides of the epoch; `format('Uv')` glued the floored
     * seconds to the millisecond field, so an instant before the epoch came out 1000 ms too low.
     */
    #[DataProvider('millisecondsAroundTheEpoch')]
    public function testMillisecondsInvertsInstantOnBothSidesOfTheEpoch(int $milliseconds): void
    {
        $instant = EnvelopeCodec::instant($milliseconds);

        static::assertNotNull($instant);
        static::assertSame($milliseconds, EnvelopeCodec::milliseconds($instant));
    }

    /**
     * At the edges of an int, instant() either refuses (null) or gives an instant milliseconds() maps back
     * exactly: never an instant whose milliseconds() overflows into a TypeError (M-api-async-05's fix-check).
     */
    public function testInstantAtTheEdgesOfAnIntRoundTripsOrRefuses(): void
    {
        foreach ([
            PHP_INT_MAX,
            PHP_INT_MAX - 511,
            PHP_INT_MIN,
            PHP_INT_MIN + 1,
            2 ** 53 + 1,
            -2 ** 53 - 1,
        ] as $milliseconds) {
            $instant = EnvelopeCodec::instant($milliseconds);

            if ($instant !== null) {
                static::assertSame($milliseconds, EnvelopeCodec::milliseconds($instant), (string) $milliseconds);
            } else {
                static::addToAssertionCount(1);
            }
        }
    }

    private const string KEY = 'a-signing-key-of-at-least-32-bytes!';

    private static function signed(string $key = self::KEY): EnvelopeCodec
    {
        return new EnvelopeCodec(new InvoiceSerializer(), [SendInvoice::class], signingKey: $key);
    }

    private static function envelope(): Envelope
    {
        return new Envelope(
            'msg-1',
            new SendInvoice('inv-1'),
            'default',
            new DateTimeImmutable('2026-10-10T09:00:00+00:00'),
        );
    }

    /**
     * S-B2-02: with a signing key, an envelope the codec wrote reads back; one changed field, a missing or a wrong
     * signature, or an entry written without the key is refused as tampered before any message is rebuilt.
     */
    public function testASignedEnvelopeReadsBackAndAnyChangeIsTampered(): void
    {
        $codec = self::signed();
        $json = $codec->encodeForDispatch(self::envelope());

        static::assertInstanceOf(Envelope::class, $codec->read($json));

        // json_decode() returns its result untyped: it is kept in a one-element list and narrowed in place.
        $decoded = [json_decode($json, true)];
        static::assertIsArray($decoded[0]);
        $entry = $decoded[0];
        foreach ([
            'attempts rewritten' => ['attempts' => 99] + $entry,
            'queue rewritten' => ['queue' => 'other'] + $entry,
            'payload rewritten' => ['payload' => '{"invoice":"inv-2"}'] + $entry,
            'signature missing' => array_diff_key($entry, ['mac' => true]),
            'signature wrong' => ['mac' => str_repeat('0', 64)] + $entry,
        ] as $case => $forged) {
            $read = $codec->read(self::json($forged));
            static::assertInstanceOf(Unreadable::class, $read, $case);
            static::assertSame(UnreadableReason::Tampered, $read->reason, $case);
        }

        $unsigned = self::codec()->encodeForDispatch(self::envelope());
        static::assertSame(
            UnreadableReason::Tampered,
            self::reasonOf($codec->read($unsigned)),
            'Written without the key.',
        );
        static::assertSame(
            UnreadableReason::Tampered,
            self::reasonOf(self::signed(bin2hex(random_bytes(32)))->read($json)),
            'Signed with another key.',
        );
    }

    /**
     * Without a key nothing changes: an entry is read whether it carries a signature or not.
     */
    public function testWithoutAKeyASignatureIsIgnored(): void
    {
        static::assertInstanceOf(
            Envelope::class,
            self::codec()->read(self::signed()->encodeForDispatch(self::envelope())),
        );
    }

    public function testRefusesASigningKeyTheKeyMaterialRuleRefuses(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('at least 32 bytes of key material');

        // 32 bytes long, one distinct byte: the length floor alone let it through.
        self::signed(str_repeat('k', 32));
    }

    private static function reasonOf(Envelope|Unreadable $read): ?UnreadableReason
    {
        return $read instanceof Unreadable ? $read->reason : null;
    }

    private static function codec(): EnvelopeCodec
    {
        return new EnvelopeCodec(new InvoiceSerializer(), [SendInvoice::class]);
    }

    private static function json(array $entry): string
    {
        return (string) json_encode($entry);
    }
}
