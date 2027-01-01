<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Fixture;

use Redis;
use RedisException;

use function is_int;
use function str_contains;

/**
 * A real Redis connection whose set-aside script fails as a dropped connection does, for the set-aside's
 * transport path; every other script runs (receive() promotes delayed messages in one, which returns a count).
 */
final class FailingSetAsideRedis extends Redis
{
    #[\Override]
    public function eval(string $script, array $args = [], int $num_keys = 0): int|false
    {
        if (str_contains($script, ':unreadable') || str_contains($script, "'MAXLEN'")) {
            throw new RedisException('read error on connection');
        }

        $result = parent::eval($script, $args, $num_keys);

        return is_int($result) ? $result : false;
    }
}
