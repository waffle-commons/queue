<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\Envelope\Enum;

/**
 * Why the codec refused a queue entry.
 */
enum UnreadableReason: string
{
    /** Not an envelope: not JSON, a missing or mistyped field, an invalid instant. */
    case Malformed = 'malformed';

    /** A message class no handler allows: a wiring mistake or a forged entry. */
    case NotAllowed = 'not-allowed';

    /** The message refused its payload with a validation error. */
    case Rejected = 'rejected';

    /** Building the message failed otherwise: a wiring error, an engine error. */
    case Failed = 'failed';

    /** The codec has a signing key and the entry's signature is missing or wrong: forged or altered (S-B2-02). */
    case Tampered = 'tampered';
}
