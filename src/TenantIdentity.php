<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use GouveaTech\Queues\Exception\InvalidMessageException;

/** A typed tenant identity, not an authorization credential. */
final class TenantIdentity
{
    public function __construct(public readonly string $type, public readonly string $value)
    {
        if ($type === 'integer') {
            $valid = preg_match('/\A(?:0|[1-9][0-9]{0,127})\z/D', $value) === 1;
        } elseif ($type === 'text') {
            $valid = preg_match('/\A[A-Za-z0-9][A-Za-z0-9._-]{0,127}\z/D', $value) === 1;
        } else {
            $valid = false;
        }
        if (!$valid) {
            throw new InvalidMessageException('Tenant identity is invalid.');
        }
    }

    /** @return array{type: string, value: string} */
    public function toArray(): array
    {
        return ['type' => $this->type, 'value' => $this->value];
    }

    /** @param array<array-key, mixed> $data */
    public static function fromArray(array $data): self
    {
        if (count($data) !== 2 || !isset($data['type'], $data['value']) || !is_string($data['type']) || !is_string($data['value'])) {
            throw new InvalidMessageException('Tenant identity has an invalid shape.');
        }

        return new self($data['type'], $data['value']);
    }
}
