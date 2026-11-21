<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use function array_key_exists;
use function array_key_first;
use function is_array;
use function is_string;

/**
 * Reads the stream replies phpredis hands back untyped.
 *
 * @internal
 */
final class StreamReply
{
    /**
     * The id and the envelope of the first entry of a stream reply
     * (`[id => ['envelope' => json]]`).
     *
     * @return array{string, string}|null
     */
    public static function firstEntry(array $entries): ?array
    {
        $id = array_key_first($entries);
        if (!is_string($id)) {
            return null;
        }

        $fields = [$entries[$id] ?? null];
        if (!is_array($fields[0]) || !array_key_exists('envelope', $fields[0]) || !is_string($fields[0]['envelope'])) {
            return null;
        }

        return [$id, $fields[0]['envelope']];
    }
}
