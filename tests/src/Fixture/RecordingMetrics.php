<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Fixture;

use Waffle\Commons\Contracts\Telemetry\Metrics\MetricsRegistryInterface;

/**
 * A metrics registry that keeps every counter increment, for the assertions.
 */
final class RecordingMetrics implements MetricsRegistryInterface
{
    /** @var list<array{name: string, value: float, labels: array<string, string>}> */
    public array $increments = [];

    #[\Override]
    public function increment(string $name, float $value = 1.0, array $labels = []): void
    {
        $this->increments[] = ['name' => $name, 'value' => $value, 'labels' => $labels];
    }

    #[\Override]
    public function observe(string $name, float $value, array $labels = []): void {}

    #[\Override]
    public function gauge(string $name, float $value, array $labels = []): void {}
}
