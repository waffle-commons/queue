<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\RedisStreams;

use InvalidArgumentException;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use Waffle\Commons\Contracts\Queue\Exception\QueueExceptionInterface;
use Waffle\Commons\Queue\Exception\InvalidQueueNameException;
use Waffle\Commons\Queue\RedisStreams\StreamOptions;
use WaffleTests\Commons\Queue\AbstractTestCase as TestCase;

#[CoversClass(StreamOptions::class)]
#[CoversClass(InvalidQueueNameException::class)]
final class StreamOptionsTest extends TestCase
{
    public function testNamesTheKeysOfAQueue(): void
    {
        $options = new StreamOptions('host-42');

        static::assertSame('host-42', $options->consumer);
        static::assertSame('waffle', $options->group);
        static::assertSame(60_000, $options->claimIdleMs);
        static::assertSame(StreamOptions::DEFAULT_UNREADABLE_MAX_LENGTH, $options->unreadableMaxLength);
        static::assertSame(10_000, StreamOptions::DEFAULT_UNREADABLE_MAX_LENGTH);
        static::assertSame(100, $options->promoteBatch);
        static::assertSame('waffle:queue:mail', $options->stream('mail'));
        static::assertSame('waffle:queue:mail:delayed', $options->delayed('mail'));
        static::assertSame('waffle:queue:mail:unreadable', $options->unreadable('mail'));
    }

    /**
     * @return iterable<string, array{array<string, string|int>, string}>
     */
    public static function invalidOptions(): iterable
    {
        yield 'no consumer' => [['consumer' => ''], 'The stream option "consumer" must not be empty.'];
        yield 'no prefix' => [['prefix' => ''], 'The stream option "prefix" must not be empty.'];
        yield 'no group' => [['group' => ''], 'The stream option "group" must not be empty.'];
        yield 'no claim idle time' => [['claimIdleMs' => 0], 'The stream option "claimIdleMs" must be at least 1.'];
        yield 'no room for unreadable entries' => [
            ['unreadableMaxLength' => 0],
            'The stream option "unreadableMaxLength" must be at least 1.',
        ];
        yield 'no promotion batch' => [['promoteBatch' => 0], 'The stream option "promoteBatch" must be at least 1.'];
    }

    /**
     * @param array<string, string|int> $override
     */
    #[DataProvider('invalidOptions')]
    public function testRefusesAnInvalidOption(array $override, string $reason): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage($reason);

        new \ReflectionClass(StreamOptions::class)->newInstanceArgs(['consumer' => 'host-42', ...$override]);
    }

    /**
     * A queue name keeps to letters, digits, `.`, `_` and `-`: no `:`, so it can never produce another
     * queue's internal keys or the dead-letter store's.
     *
     * @return iterable<string, array{string}>
     */
    public static function invalidQueueNames(): iterable
    {
        yield 'empty' => [''];
        yield 'a colon' => ['failed:order'];
        yield 'another queue\'s delayed set' => ['emails:delayed'];
        yield 'a space' => ['my queue'];
        yield 'a glob' => ['emails*'];
        yield 'too long' => [str_repeat('q', 201)];
        yield 'a line break' => ["mail\ninjected"];
        yield 'the dead-letter store\'s hash' => ['failed'];
    }

    #[DataProvider('invalidQueueNames')]
    public function testRefusesAQueueNameThatCouldCollide(string $queue): void
    {
        $options = new StreamOptions('worker-1');

        foreach ([$options->stream(...), $options->delayed(...), $options->unreadable(...)] as $key) {
            try {
                $key($queue);
                static::fail('The name was accepted.');
            } catch (InvalidQueueNameException $exception) {
                static::assertInstanceOf(InvalidArgumentException::class, $exception);
                static::assertInstanceOf(QueueExceptionInterface::class, $exception);
                static::assertStringStartsWith('A queue name', $exception->getMessage());
                static::assertDoesNotMatchRegularExpression('/[^\x20-\x7E]/', $exception->getMessage());
            }
        }
    }

    public function testAcceptsAQueueNameOfTheAllowedCharacters(): void
    {
        $options = new StreamOptions('worker-1', 'p:');

        static::assertSame('p:emails.v2_high-prio', $options->stream('emails.v2_high-prio'));
        static::assertSame('p:FAILED', $options->stream('FAILED'), 'Only the exact reserved name: its key differs.');
        static::assertSame('p:a:delayed', $options->delayed('a'));
        static::assertSame('p:a:unreadable', $options->unreadable('a'));
    }
}
