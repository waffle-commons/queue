<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Fixture;

use Psr\Log\AbstractLogger;
use Stringable;

/**
 * A PSR-3 logger that keeps what it is told, for the assertions.
 */
final class RecordingLogger extends AbstractLogger
{
    /** @var list<array{level: string, message: string, context: array<string, scalar|null>}> */
    public array $records = [];

    #[\Override]
    public function log($level, string|Stringable $message, array $context = []): void
    {
        // Only the scalar values are kept: what the queue logs is scalar, and anything else would be a bug.
        $kept = [];
        foreach (array_keys($context) as $key) {
            if (!is_string($key) || !array_key_exists($key, $context)) {
                continue;
            }

            if (!is_scalar($context[$key]) && $context[$key] !== null) {
                continue;
            }

            $kept[$key] = $context[$key];
        }

        $this->records[] = [
            'level' => is_string($level) ? $level : 'unknown',
            'message' => (string) $message,
            'context' => $kept,
        ];
    }
}
