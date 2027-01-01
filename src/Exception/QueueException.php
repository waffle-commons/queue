<?php

declare(strict_types=1);

namespace Waffle\Commons\Queue\Exception;

use Redis;
use RedisException;
use RuntimeException;
use Throwable;
use Waffle\Commons\Contracts\Queue\Envelope;
use Waffle\Commons\Contracts\Queue\Exception\QueueExceptionInterface;

use function sprintf;

/**
 * A queue transport failure: Redis is unreachable or refused a command, the pool
 * hands out something else than an ext-redis client, or a message cannot be
 * encoded ([QUEUE-02]).
 */
final class QueueException extends RuntimeException implements QueueExceptionInterface
{
    /**
     * A transport failure while setting an entry aside, without the transport's exception: that exception's
     * internal frame would hold the whole entry, whatever the queue marks sensitive. Its message is kept.
     */
    public static function setAsideTransport(Throwable $failure): self
    {
        return new self('The queue transport failed while setting an entry aside: ' . $failure->getMessage());
    }

    /**
     * Redis failed while running a command. Its exception is not chained: phpredis's own frames in it hold the
     * command's arguments, so the whole envelope, whatever the queue marks sensitive. Its message is kept.
     */
    public static function command(RedisException $failure): self
    {
        return new self('The queue transport failed: ' . $failure->getMessage());
    }

    /**
     * No connection could be leased: no command ran, so the pool's exception is chained.
     */
    public static function transport(Throwable $previous): self
    {
        return new self('The queue transport failed: ' . $previous->getMessage(), 0, $previous);
    }

    /**
     * Redis answered a command with an error instead of throwing: phpredis
     * reports server errors (a key of the wrong type, a failing script) as a
     * `false` reply and the last error.
     */
    public static function refused(Redis $redis): self
    {
        $error = $redis->getLastError();
        $redis->clearLastError();

        return new self('Redis refused the command: ' . ($error ?? 'no reason given') . '.');
    }

    public static function unexpectedClient(object $client): self
    {
        return new self(sprintf('The Redis pool hands out a "%s", not an ext-redis client.', $client::class));
    }

    public static function notReceived(Envelope $envelope): self
    {
        return new self(sprintf('Message "%s" has no receipt: it was not received from this queue.', $envelope->id));
    }

    /**
     * A message whose payload the consumer's serializer would refuse: it is refused at dispatch instead.
     */
    public static function outOfBounds(Envelope $envelope, string $why): self
    {
        return new self(sprintf(
            'Message "%s" cannot be dispatched: its payload is %s, which the consumer would refuse.',
            $envelope->id,
            $why,
        ));
    }

    public static function unencodable(Envelope $envelope, Throwable $previous): self
    {
        return new self(
            sprintf('Message "%s" cannot be encoded: %s', $envelope->id, $previous->getMessage()),
            0,
            $previous,
        );
    }
}
