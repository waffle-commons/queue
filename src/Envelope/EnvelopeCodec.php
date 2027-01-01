<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\Envelope;

use DateTimeImmutable;
use InvalidArgumentException;
use JsonException;
use stdClass;
use Throwable;
use Waffle\Commons\Contracts\Exception\Validation\ValidationExceptionInterface;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\MessageInterface;
use Waffle\Commons\Contracts\Serializer\DtoSerializerInterface;
use Waffle\Commons\Contracts\Serializer\Exception\SerializerExceptionInterface;
use Waffle\Commons\Queue\Envelope\Enum\UnreadableReason;
use Waffle\Commons\Queue\Exception\QueueException;

use function array_key_exists;
use function array_keys;
use function is_array;
use function is_int;
use function is_string;
use function json_decode;
use function json_validate;
use function preg_match;
use function sprintf;
use function strlen;

/**
 * Writes an envelope as JSON for a queue, and reads it back ([QUEUE-02]).
 *
 * The message travels as the serializer's JSON (the contracts'
 * `DtoSerializerInterface`), next to its class name, the envelope's id, queue,
 * failed attempts, availability instant (milliseconds) and trace context. Reading
 * rebuilds the message only for an allowed class, through its constructor, so
 * its validation runs again; anything else — malformed JSON, an unknown class, a
 * payload the message refuses — reads as nothing, with the reason
 * ({@see Unreadable}). A queue is an input channel: nothing is ever
 * `unserialize()`d.
 */
final readonly class EnvelopeCodec
{
    /**
     * An ASCII PHP class name, namespaced or not. PHP also allows bytes above 0x7f,
     * but a reported type keeps to ASCII, so no control or bidirectional character
     * reaches a log.
     */
    private const string CLASS_NAME = '/^\\\\?[A-Za-z_][A-Za-z0-9_]*(\\\\[A-Za-z_][A-Za-z0-9_]*)*$/D';

    /** The most failed attempts an entry may claim: far above any --max-attempts, far below PHP_INT_MAX. */
    public const int MAX_ATTEMPTS = 1_000_000;

    /** The seconds an instant() may stand for: milliseconds() maps any of them back without overflowing an int. */
    private const int MAX_SECONDS = 9_223_372_036_854_775;

    private const int MIN_SECONDS = -9_223_372_036_854_775;

    /** An envelope id as it may reach a log or a console: printable, at most 64 characters. */
    private const string ID = '/^[A-Za-z0-9._-]{1,64}$/D';

    /** The fewest bytes of key material a signing key must carry: 256 bits, the floor the framework sets for an HMAC-SHA256 key. */
    public const int MIN_SIGNING_KEY_BYTES = EnvelopeSigner::MIN_KEY_BYTES;

    /** Signs and checks every envelope when the codec has a key (S-B2-02); null: unsigned. */
    private ?EnvelopeSigner $signer;

    /** The serializer's own default body limit (its JsonCodec::DEFAULT_MAX_BYTES). */
    public const int DEFAULT_MAX_PAYLOAD_BYTES = 1_048_576;

    /** The serializer's own default nesting limit (its JsonCodec::DEFAULT_MAX_DEPTH). */
    public const int DEFAULT_MAX_PAYLOAD_DEPTH = 64;

    /**
     * Give the codec the limits the consumer's serializer decodes with, so a
     * message it would refuse is refused at dispatch, where the producer sees
     * the error, rather than set aside on its first delivery.
     *
     * @param list<class-string<MessageInterface>> $messages        The message classes it rebuilds (those a handler handles).
     * @param int                                  $maxPayloadBytes The longest payload encoded, in bytes.
     * @param int                                  $maxPayloadDepth The deepest payload nesting encoded.
     * @param string|null                          $signingKey      A secret the key-material rule accepts (at least
     *                                                              32 bytes of key material, `openssl rand -hex 32`):
     *                                                              every envelope is then signed, and one without a
     *                                                              valid signature is refused as tampered (S-B2-02).
     *                                                              Null: unsigned.
     *
     * @throws InvalidArgumentException When a limit is not positive, or the key-material rule refuses the signing key.
     */
    public function __construct(
        private DtoSerializerInterface $serializer,
        private array $messages,
        private int $maxPayloadBytes = self::DEFAULT_MAX_PAYLOAD_BYTES,
        private int $maxPayloadDepth = self::DEFAULT_MAX_PAYLOAD_DEPTH,
        #[\SensitiveParameter]
        ?string $signingKey = null,
    ) {
        if ($maxPayloadBytes < 1 || $maxPayloadDepth < 1) {
            throw new InvalidArgumentException('The payload limits of an envelope codec must be positive.');
        }

        $this->signer = $signingKey === null ? null : new EnvelopeSigner($signingKey);
    }

    /**
     * The envelope as a new message on a queue: the payload is first checked
     * against the consumer's limits, so the producer gets the error. Use it for
     * a dispatch; {@see self::encode()} re-encodes a message already received.
     *
     * @throws SerializerExceptionInterface When the message is not a DTO the serializer handles.
     * @throws JsonException                When the envelope cannot be encoded.
     * @throws QueueException               When the payload is longer or deeper than the consumer decodes.
     */
    public function encodeForDispatch(Envelope $envelope): string
    {
        $payload = $this->serializer->serialize($envelope->message);
        if (strlen($payload) > $this->maxPayloadBytes) {
            throw QueueException::outOfBounds($envelope, sprintf('longer than %d bytes', $this->maxPayloadBytes));
        }

        if (!json_validate($payload, $this->maxPayloadDepth)) {
            throw QueueException::outOfBounds($envelope, sprintf('nested deeper than %d', $this->maxPayloadDepth));
        }

        return $this->write($envelope, $payload);
    }

    /**
     * The envelope as JSON, unbounded: a retry or a dead letter re-encodes a
     * message the worker already read, and refusing it there would leave the
     * delivery pending and stop the worker on it again and again.
     *
     * @throws SerializerExceptionInterface When the message is not a DTO the serializer handles.
     * @throws JsonException                When the envelope cannot be encoded.
     */
    public function encode(Envelope $envelope): string
    {
        return $this->write($envelope, $this->serializer->serialize($envelope->message));
    }

    /**
     * @throws JsonException When the envelope cannot be encoded.
     */
    private function write(Envelope $envelope, #[\SensitiveParameter] string $payload): string
    {
        $entry = [
            'id' => $envelope->id,
            'type' => $envelope->message::class,
            'queue' => $envelope->queue,
            'payload' => $payload,
            'attempts' => $envelope->attempts,
            'available_at' => self::milliseconds($envelope->availableAt),
            'trace' => $envelope->traceContext === [] ? new stdClass() : $envelope->traceContext,
        ];
        if ($this->signer !== null) {
            $entry['mac'] = $this->signer->sign([
                $envelope->id,
                $envelope->message::class,
                $envelope->queue,
                $payload,
                $entry['attempts'],
                $entry['available_at'],
                $envelope->traceContext,
            ]);
        }

        return JsonEncoder::encode($entry);
    }

    /**
     * The envelope a queue entry holds, or null when the entry is not one this
     * codec reads ({@see self::read()} says why).
     */
    public function decode(#[\SensitiveParameter] string $json): ?Envelope
    {
        $read = $this->read($json);

        return $read instanceof Envelope ? $read : null;
    }

    /**
     * The envelope a queue entry holds, or why the codec refuses it.
     */
    public function read(#[\SensitiveParameter] string $json): Envelope|Unreadable
    {
        try {
            // json_decode() returns its result untyped: it is kept in a one-element
            // list and narrowed in place, never bound on its own.
            $decoded = [json_decode($json, true, 16, JSON_THROW_ON_ERROR)];
        } catch (JsonException) {
            return new Unreadable(UnreadableReason::Malformed);
        }

        if (!is_array($decoded[0])) {
            return new Unreadable(UnreadableReason::Malformed);
        }

        $entry = $decoded[0];
        $id = self::text($entry, 'id');
        $type = self::text($entry, 'type');
        $queue = self::text($entry, 'queue');
        $payload = self::text($entry, 'payload');
        $attempts = self::integer($entry, 'attempts');
        $availableAt = self::integer($entry, 'available_at');
        $trace = self::trace($entry);
        if (
            $id === null
            || $type === null
            || $queue === null
            || $payload === null
            || $attempts === null
            || $availableAt === null
            || $trace === null
        ) {
            return new Unreadable(UnreadableReason::Malformed, self::reported($type));
        }

        // An entry is untrusted: an id that could break a log or console line, or a count of attempts that no
        // dispatcher writes (and that would overflow on the next attempt), is not an envelope.
        if (preg_match(self::ID, $id) !== 1 || $attempts > self::MAX_ATTEMPTS) {
            return new Unreadable(UnreadableReason::Malformed, self::reported($type));
        }

        if (!json_validate($payload)) {
            return new Unreadable(UnreadableReason::Malformed, self::reported($type));
        }

        // Signed (S-B2-02): checked before any message is rebuilt, so forged data never reaches a constructor.
        if (
            $this->signer !== null
            && !$this->signer->verifies(
                [$id, $type, $queue, $payload, $attempts, $availableAt, $trace],
                self::text($entry, 'mac'),
            )
        ) {
            return new Unreadable(UnreadableReason::Tampered, self::reported($type));
        }

        $message = $this->rebuild($type, $payload);
        if ($message instanceof Unreadable) {
            return $message;
        }

        $instant = self::instant($availableAt);
        if ($instant === null) {
            return new Unreadable(UnreadableReason::Malformed, self::reported($type));
        }

        try {
            return new Envelope($id, $message, $queue, $instant, $attempts, $trace);
        } catch (InvalidArgumentException) {
            return new Unreadable(UnreadableReason::Malformed, self::reported($type));
        }
    }

    /**
     * An instant as whole milliseconds since the Unix epoch.
     */
    public static function milliseconds(DateTimeImmutable $instant): int
    {
        // The seconds times 1000 plus the millisecond field: `format('Uv')` glued the floored seconds to the
        // milliseconds as text, 1000 ms too low before the epoch (M-api-async-05).
        return ($instant->getTimestamp() * 1000) + (int) $instant->format('v');
    }

    /**
     * The UTC instant a number of milliseconds since the Unix epoch stands for.
     */
    public static function instant(int $milliseconds): ?DateTimeImmutable
    {
        // Exact integer arithmetic (a float division loses the last digits near the ends of an int), and null where
        // milliseconds() could not map the instant back without overflowing.
        $remainder = $milliseconds % 1000;
        if ($remainder < 0) {
            $remainder += 1000;
        }

        // An exact multiple of 1000, so the division is exact (PHP returns an int for it).
        $seconds = (int) (($milliseconds - $remainder) / 1000);
        if ($seconds > self::MAX_SECONDS || $seconds < self::MIN_SECONDS) {
            return null;
        }

        $instant = DateTimeImmutable::createFromFormat('U.v', sprintf('%d.%03d', $seconds, $remainder));

        return $instant === false ? null : $instant;
    }

    private function rebuild(string $type, #[\SensitiveParameter] string $payload): MessageInterface|Unreadable
    {
        foreach ($this->messages as $class) {
            if ($class !== $type) {
                continue;
            }

            try {
                return $this->serializer->deserialize($payload, $class);
            } catch (ValidationExceptionInterface) {
                // The message refused its payload: the reason is enough, and its message may quote the payload.
                return new Unreadable(UnreadableReason::Rejected, self::reported($type));
            } catch (Throwable $failure) {
                // A queue is an input channel: whatever a payload makes the message class
                // throw, the entry is unreadable. It must never stop the worker reading it,
                // or every worker would stop on it in turn; the cause is reported instead.
                return new Unreadable(
                    UnreadableReason::Failed,
                    self::reported($type),
                    $failure::class,
                    $failure->getMessage(),
                );
            }
        }

        return new Unreadable(UnreadableReason::NotAllowed, self::reported($type));
    }

    /**
     * The type an entry names, as it may be logged and stored: an ASCII class name
     * of at most 255 characters, else null. The entry comes from the queue, so its type
     * is untrusted: an unbounded or multi-line value must not reach a log.
     */
    private static function reported(?string $type): ?string
    {
        return $type !== null && strlen($type) <= 255 && preg_match(self::CLASS_NAME, $type) === 1 ? $type : null;
    }

    private static function text(array $entry, string $key): ?string
    {
        return array_key_exists($key, $entry) && is_string($entry[$key]) && $entry[$key] !== '' ? $entry[$key] : null;
    }

    private static function integer(array $entry, string $key): ?int
    {
        return array_key_exists($key, $entry) && is_int($entry[$key]) ? $entry[$key] : null;
    }

    /**
     * The trace context: string keys and string values only.
     *
     * @return array<string, string>|null
     */
    private static function trace(array $entry): ?array
    {
        if (!array_key_exists('trace', $entry) || !is_array($entry['trace'])) {
            return null;
        }

        $raw = $entry['trace'];
        $trace = [];
        foreach (array_keys($raw) as $key) {
            if (!is_string($key) || !array_key_exists($key, $raw) || !is_string($raw[$key])) {
                return null;
            }

            $trace[$key] = $raw[$key];
        }

        return $trace;
    }
}
