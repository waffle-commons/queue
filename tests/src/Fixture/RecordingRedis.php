<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Fixture;

use Redis;

use function is_int;

/**
 * A real Redis connection that records the writes it sends, for the tests that pin one script per operation: a
 * per-connection record, so another client of the shared Redis cannot disturb it (unlike INFO commandstats).
 */
final class RecordingRedis extends Redis
{
    /** @var list<string> */
    public array $calls = [];

    /**
     * Every queue script returns a count, so the result is narrowed to an int here.
     */
    #[\Override]
    public function eval(string $script, array $args = [], int $num_keys = 0): int|false
    {
        $this->calls[] = 'eval';
        $result = parent::eval($script, $args, $num_keys);

        return is_int($result) ? $result : false;
    }

    #[\Override]
    public function xAck(string $key, string $group, array $ids): int|false
    {
        $this->calls[] = 'xAck';
        $acked = parent::xAck($key, $group, $ids);

        return is_int($acked) ? $acked : false;
    }

    #[\Override]
    public function xDel(string $key, array $ids): Redis|int|false
    {
        $this->calls[] = 'xDel';

        return parent::xDel($key, $ids);
    }

    #[\Override]
    public function hDel(string $key, string $field, string ...$other_fields): Redis|int|false
    {
        $this->calls[] = 'hDel';

        return parent::hDel($key, $field, ...$other_fields);
    }
}
