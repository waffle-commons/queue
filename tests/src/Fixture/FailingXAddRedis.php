<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Fixture;

use Redis;
use RedisException;

/**
 * A real Redis connection whose XADD fails as a dropped connection does, for the set-aside's transport path.
 */
final class FailingXAddRedis extends Redis
{
    #[\Override]
    public function xAdd(
        string $key,
        string $id,
        #[\SensitiveParameter]
        array $values,
        int $maxlen = 0,
        bool $approx = false,
        bool $nomkstream = false,
    ): Redis|string|false {
        throw new RedisException('read error on connection');
    }
}
