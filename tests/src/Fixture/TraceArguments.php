<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Fixture;

use Throwable;

use function is_array;
use function is_string;
use function str_contains;
use function str_ends_with;
use function str_starts_with;
use function var_export;

/**
 * Reads the arguments a trace records (`zend.exception_ignore_args=0`, as in development).
 */
final readonly class TraceArguments
{
    /**
     * The classes of the frames, across the exception chain, whose string or array arguments hold the needle: the
     * queue's, and phpredis's and PHP's internal ones (`php`), which hold what they were given whatever the queue
     * marks sensitive. The tests' and PHPUnit's own frames pass it in on purpose.
     *
     * @return list<string>
     */
    public static function holding(Throwable $exception, string $needle): array
    {
        $classes = [];
        for ($current = $exception; $current !== null; $current = $current->getPrevious()) {
            foreach ($current->getTrace() as $frame) {
                $class = $frame['class'] ?? null;
                $class ??= 'php';
                if (!is_string($class) || str_starts_with($class, 'PHPUnit\\') || str_ends_with($class, 'Test')) {
                    continue;
                }

                if (self::holds($frame['args'] ?? [], $needle)) {
                    $classes[] = $class;
                }
            }
        }

        return $classes;
    }

    /**
     * Whether a string or an array among the arguments holds the needle. Objects are skipped: an exception argument
     * carries its own trace, which holding() reads.
     *
     * @param list<string|int|float|bool|array|object|null> $arguments
     */
    private static function holds(array $arguments, string $needle): bool
    {
        foreach ($arguments as $argument) {
            if (!is_string($argument) && !is_array($argument)) {
                continue;
            }

            if (str_contains(var_export($argument, true), $needle)) {
                return true;
            }
        }

        return false;
    }
}
