<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use function array_key_exists;
use function array_key_first;
use function is_array;
use function is_string;
use function json_encode;

/**
 * Reads the stream replies phpredis hands back untyped.
 *
 * @internal
 */
final class StreamReply
{
    /**
     * The id, the envelope and the raw fields of the first entry of a stream reply
     * (`[id => ['envelope' => json]]`). The envelope is null when the entry has no
     * string `envelope` field: such an entry is set aside with its raw fields.
     *
     * @return array{string, string|null, string}|null
     */
    public static function firstEntry(array $entries): ?array
    {
        $id = array_key_first($entries);
        if (!is_string($id)) {
            return null;
        }

        $fields = [$entries[$id] ?? null];
        if (!is_array($fields[0])) {
            return [$id, null, '{}'];
        }

        $envelope =
            array_key_exists('envelope', $fields[0])
            && is_string($fields[0]['envelope'])
            && $fields[0]['envelope'] !== ''
                ? $fields[0]['envelope']
                : null;

        // Invalid UTF-8 is substituted, not lost: the raw fields are the only trace of what was set aside.
        return [
            $id,
            $envelope,
            (string) json_encode(
                $fields[0],
                JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_INVALID_UTF8_SUBSTITUTE,
            ),
        ];
    }
}
