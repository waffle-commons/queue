<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\RedisStreams;

use InvalidArgumentException;
use Redis;
use RedisException;
use Waffle\Commons\Queue\Envelope\Enum\UnreadableReason;
use Waffle\Commons\Queue\Envelope\Unreadable;
use Waffle\Commons\Queue\Exception\QueueException;
use Waffle\Commons\Queue\QueueObservers;

/**
 * Sets aside the entries the consumer cannot hand out (M-api-async-07): each
 * goes to the queue's capped `:unreadable` stream with its reason, is settled
 * and deleted in one script, then reported: a log line and a counter, neither
 * of which carries the payload.
 *
 * Stateless: it works on the client the consumer leased.
 *
 * @internal The consumer's own plumbing, not part of the queue's public API.
 */
final readonly class UnreadableEntries
{
    /**
     * Copies an entry to the capped `:unreadable` stream, then settles and deletes it, atomically (M-api-async-13).
     * KEYS: the stream, the unreadable stream. ARGV: group, entry id, max length, entry, reason, type, error.
     */
    private const string SET_ASIDE = <<<'LUA'
        redis.call('XADD', KEYS[2], 'MAXLEN', ARGV[3], '*',
            'entry', ARGV[4], 'from', ARGV[2], 'reason', ARGV[5], 'type', ARGV[6], 'error', ARGV[7])
        redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
        redis.call('XDEL', KEYS[1], ARGV[2])
        return 1
        LUA;

    public function __construct(
        private StreamOptions $options,
        private QueueObservers $observers,
    ) {}

    /**
     * Moves an entry the codec refused out of the way, settles it, and reports
     * it: a warning, or an error for a class no handler allows, a tampered entry
     * and an unexpected failure.
     *
     * @throws QueueException           When Redis refuses the script or fails while running it.
     * @throws InvalidArgumentException When the queue name is not a valid one.
     */
    public function setAside(
        Redis $redis,
        string $queue,
        string $entryId,
        #[\SensitiveParameter]
        string $json,
        Unreadable $why,
    ): void {
        $stream = $this->options->stream($queue);
        try {
            // One script: capped (exact MAXLEN) copy, then settle and delete, so a stop in between leaves no copy.
            $setAside = [$redis->eval(
                self::SET_ASIDE,
                [
                    $stream,
                    $this->options->unreadable($queue),
                    $this->options->group,
                    $entryId,
                    (string) $this->options->unreadableMaxLength,
                    $json,
                    $why->reason->value,
                    $why->type ?? '',
                    $why->error ?? '',
                ],
                2,
            )];
            if ($setAside[0] === false) {
                throw QueueException::refused($redis);
            }
        } catch (RedisException $failure) {
            // Not chained: phpredis's own frame in it holds the entry (see QueueException::setAsideTransport()).
            throw QueueException::setAsideTransport($failure);
        }

        $this->report($queue, $entryId, $why);
    }

    private function report(string $queue, string $entryId, Unreadable $why): void
    {
        $context = [
            'queue' => $queue,
            'entry' => $entryId,
            'type' => $why->type,
            'reason' => $why->reason->value,
            // The exception's class, never its message: a message class may quote its input in one.
            'error' => $why->error,
        ];
        $message = 'Queue entry set aside as unreadable ({reason}).';
        match ($why->reason) {
            UnreadableReason::NotAllowed,
            UnreadableReason::Failed,
            UnreadableReason::Tampered,
                => $this->observers->logger->error($message, $context),
            UnreadableReason::Malformed, UnreadableReason::Rejected => $this->observers->logger->warning(
                $message,
                $context,
            ),
        };
        $this->observers->metrics?->increment(QueueObservers::UNREADABLE_METRIC, 1.0, [
            'queue' => $queue,
            'reason' => $why->reason->value,
        ]);
    }
}
