<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue;

use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Waffle\Commons\Contracts\Telemetry\Metrics\MetricsRegistryInterface;

/**
 * Where the queue reports what it sets aside: a log line for every entry the codec refused or a dead letter
 * the store skips, and a counter on `/waffle-metrics`. Every observer is optional.
 */
final readonly class QueueObservers
{
    /** Entries set aside as unreadable, labelled by queue and reason. */
    public const string UNREADABLE_METRIC = 'waffle_queue_unreadable_total';

    public function __construct(
        public LoggerInterface $logger = new NullLogger(),
        public ?MetricsRegistryInterface $metrics = null,
    ) {}
}
