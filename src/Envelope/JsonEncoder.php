<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\Envelope;

use JsonException;

use function json_encode;
use function json_last_error;
use function json_last_error_msg;

/**
 * Encodes what the queue writes. The JsonException json_encode() throws by itself keeps the whole value, payload
 * included, in its internal frame, past any `#[\SensitiveParameter]`; the one built here starts in a redacted frame.
 *
 * @internal The queue's own plumbing, not part of its public API.
 */
final readonly class JsonEncoder
{
    /**
     * @param array<int|string|array<string, string>|object> $value
     *
     * @throws JsonException When a string is not valid UTF-8.
     */
    public static function encode(#[\SensitiveParameter] array $value): string
    {
        $json = json_encode($value, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        if ($json === false) {
            throw new JsonException(json_last_error_msg(), json_last_error());
        }

        return $json;
    }
}
