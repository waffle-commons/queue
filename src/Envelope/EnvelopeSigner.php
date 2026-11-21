<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\Envelope;

use InvalidArgumentException;
use JsonException;

use function hash_equals;
use function hash_hmac;
use function json_encode;
use function sprintf;
use function strlen;

/**
 * Signs an envelope's fields and checks a signature (S-B2-02): HMAC-SHA256 under a secret of at least 32 bytes, over
 * a canonical encoding of the fields (id, type, queue, payload, attempts, available at, trace), so the signature does
 * not depend on how the entry's JSON is spaced or escaped. Stateless apart from the key it is built with.
 *
 * @internal The codec's; applications give the key to EnvelopeCodec.
 */
final readonly class EnvelopeSigner
{
    /** The shortest key accepted: 256 bits, the floor the framework sets for an HMAC-SHA256 key. */
    public const int MIN_KEY_BYTES = 32;

    /**
     * @throws InvalidArgumentException When the key is shorter than 32 bytes.
     */
    public function __construct(
        #[\SensitiveParameter]
        private string $key,
    ) {
        if (strlen($key) < self::MIN_KEY_BYTES) {
            throw new InvalidArgumentException(sprintf(
                'An envelope signing key must be at least %d bytes.',
                self::MIN_KEY_BYTES,
            ));
        }
    }

    /**
     * What var_dump() and print_r() show: never the key (a dump of the codec or of a trace holding it included).
     *
     * @return array{key: string}
     */
    public function __debugInfo(): array
    {
        return ['key' => '[redacted]'];
    }

    /**
     * @param list<int|string|array<string, string>> $fields
     *
     * @throws JsonException When the fields cannot be encoded.
     */
    public function sign(array $fields): string
    {
        return hash_hmac(
            'sha256',
            json_encode($fields, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
            $this->key,
        );
    }

    /**
     * Whether a signature is the one of these fields, compared in constant time; a missing one never is.
     *
     * @param list<int|string|array<string, string>> $fields
     */
    public function verifies(array $fields, ?string $signature): bool
    {
        if ($signature === null) {
            return false;
        }

        try {
            return hash_equals($this->sign($fields), $signature);
        } catch (JsonException) {
            return false;
        }
    }
}
