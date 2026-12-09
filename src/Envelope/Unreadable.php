<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\Envelope;

use Waffle\Commons\Queue\Envelope\Enum\UnreadableReason;

/**
 * A queue entry the codec refused, and why. It never carries the payload: only an unexpected failure keeps
 * its exception's class and message. The driver logs the class only, since a message class may quote its
 * input in an exception's message.
 */
final readonly class Unreadable
{
    /**
     * @param string|null $type   The message class the entry names, when it names one.
     * @param string|null $error  The class of the exception a failure raised.
     * @param string|null $detail The message of that exception, for a failure only.
     */
    public function __construct(
        public UnreadableReason $reason,
        public ?string $type = null,
        public ?string $error = null,
        public ?string $detail = null,
    ) {}
}
