<?php

declare(strict_types=1);

namespace WaffleTests\Commons\Queue\Fixture;

use DomainException;
use Throwable;
use Waffle\Commons\Contracts\Serializer\DtoSerializerInterface;

/**
 * A serializer whose decoding fails, and which keeps what it threw: its trace shows the frames the codec called it
 * from, which the codec itself never lets out.
 */
final class ThrowingSerializer implements DtoSerializerInterface
{
    public private(set) ?Throwable $thrown = null;

    #[\Override]
    public function supports(string $class): bool
    {
        return true;
    }

    #[\Override]
    public function denormalize(#[\SensitiveParameter] array $data, string $class): never
    {
        throw $this->thrown = new DomainException('The invoice numbering service is down.');
    }

    #[\Override]
    public function deserialize(#[\SensitiveParameter] string $json, string $class): never
    {
        throw $this->thrown = new DomainException('The invoice numbering service is down.');
    }

    #[\Override]
    public function serialize(object $dto): string
    {
        return new InvoiceSerializer()->serialize($dto);
    }
}
