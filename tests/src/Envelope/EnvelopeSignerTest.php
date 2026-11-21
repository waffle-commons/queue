<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Envelope;

use InvalidArgumentException;
use PHPUnit\Framework\Attributes\CoversClass;
use Waffle\Commons\Queue\Envelope\EnvelopeSigner;
use WaffleTests\Commons\Queue\AbstractTestCase as TestCase;

use function print_r;
use function str_repeat;
use function strlen;

/**
 * S-B2-02: the envelope signature, on its own.
 */
#[CoversClass(EnvelopeSigner::class)]
final class EnvelopeSignerTest extends TestCase
{
    private const string KEY = 'a-signing-key-of-at-least-32-bytes!';

    public function testASignatureVerifiesItsOwnFieldsOnly(): void
    {
        $signer = new EnvelopeSigner(self::KEY);
        $fields = ['msg-1', 'App\\Message', 'default', '{}', 0, 1_000, ['traceparent' => 'x']];
        $signature = $signer->sign($fields);

        static::assertSame(64, strlen($signature), 'A hex HMAC-SHA256.');
        static::assertTrue($signer->verifies($fields, $signature));
        static::assertFalse($signer->verifies([
            'msg-1',
            'App\\Message',
            'default',
            '{}',
            1,
            1_000,
            ['traceparent' => 'x'],
        ], $signature));
        static::assertFalse($signer->verifies($fields, null), 'A missing signature never verifies.');
    }

    public function testFieldsThatCannotBeEncodedNeverVerify(): void
    {
        static::assertFalse(new EnvelopeSigner(self::KEY)->verifies(["\xB1\x31"], str_repeat('0', 64)));
    }

    public function testADumpNeverShowsTheKey(): void
    {
        $signer = new EnvelopeSigner(self::KEY);

        static::assertStringNotContainsString(self::KEY, print_r($signer, true));
        static::assertStringContainsString('[redacted]', print_r($signer, true));
    }

    public function testRefusesAKeyShorterThan32Bytes(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('An envelope signing key must be at least 32 bytes.');

        new EnvelopeSigner(str_repeat('k', 31));
    }
}
