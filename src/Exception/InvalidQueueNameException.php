<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\Exception;

use InvalidArgumentException;
use Waffle\Commons\Contracts\Queue\Exception\QueueExceptionInterface;

use function preg_replace;
use function sprintf;
use function substr;

/**
 * A queue name the Redis Streams driver refuses: a character outside letters, digits, `.`, `_` and `-`, more than
 * 200 of them, or a reserved name. It is an `InvalidArgumentException`, as before, and a queue exception, so a
 * caller that catches the contracts' `QueueExceptionInterface` sees it too.
 */
final class InvalidQueueNameException extends InvalidArgumentException implements QueueExceptionInterface
{
    public static function charset(string $queue): self
    {
        return new self(sprintf(
            'A queue name keeps to letters, digits, ".", "_" and "-" (at most 200), "%s" given.',
            self::printable($queue),
        ));
    }

    public static function reserved(string $queue): self
    {
        return new self(sprintf('A queue name must not be "%s": it is reserved.', $queue));
    }

    /**
     * The name as it may be logged: at most 64 bytes, each one outside printable ASCII shown as `?`, so a
     * line break or a control character never reaches a log line or a health report.
     */
    private static function printable(string $queue): string
    {
        return preg_replace('/[^\x20-\x7E]/', '?', substr($queue, 0, 64)) ?? '?';
    }
}
