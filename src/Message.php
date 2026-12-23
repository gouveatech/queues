<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateTimeImmutable;
use GouveaTech\Queues\Exception\InvalidMessageException;
use GouveaTech\Queues\Validation\JsonData;

/** Immutable application message. Handler names are registry keys, never payload-selected class names. */
final class Message
{
    /** @var array<string|int, mixed> */
    public readonly array $payload;

    /** @var array<string|int, mixed> */
    public readonly array $metadata;

    public readonly string $id;

    /**
     * @param array<string|int, mixed> $payload
     * @param array<string|int, mixed> $metadata
     */
    public function __construct(
        public readonly string $handler,
        array $payload = [],
        public readonly string $queue = 'default',
        public readonly int $priority = 0,
        public readonly ?DateTimeImmutable $availableAt = null,
        array $metadata = [],
        public readonly ?TenantIdentity $tenant = null,
        public readonly ?string $idempotencyKey = null,
        ?string $id = null,
    ) {
        if (preg_match('/\A[a-z][a-z0-9_.:-]{0,127}\z/D', $handler) !== 1) {
            throw new InvalidMessageException('Handler names must be lowercase registered identifiers.');
        }
        if (preg_match('/\A[A-Za-z0-9][A-Za-z0-9._-]{0,62}\z/D', $queue) !== 1) {
            throw new InvalidMessageException('Queue names must be 1 to 63 safe ASCII characters.');
        }
        if ($priority < 0 || $priority > 9) {
            throw new InvalidMessageException('Queue priority must be between 0 and 9.');
        }
        if ($idempotencyKey !== null && preg_match('/\A[A-Za-z0-9._:-]{1,128}\z/D', $idempotencyKey) !== 1) {
            throw new InvalidMessageException('Idempotency keys must be 1 to 128 safe ASCII characters.');
        }
        if ($availableAt !== null) {
            Timestamp::toMilliseconds($availableAt); // refuses dates a driver could store but never decode
        }
        $this->id = $id ?? self::newId();
        if (preg_match('/\A[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\z/D', $this->id) !== 1) {
            throw new InvalidMessageException('Message ID must be a lowercase UUID version 4.');
        }
        $this->payload = JsonData::validate($payload, JsonData::MAX_PAYLOAD_BYTES, 'Message payload');
        foreach (array_keys($metadata) as $key) {
            if (!is_string($key)) {
                throw new InvalidMessageException('Message metadata keys must be strings.');
            }
        }
        $this->metadata = JsonData::validate($metadata, JsonData::MAX_METADATA_BYTES, 'Message metadata');
    }

    /** @return array<string, mixed> */
    public function toArray(): array
    {
        return [
            'id' => $this->id,
            'handler' => $this->handler,
            'queue' => $this->queue,
            'priority' => $this->priority,
            'available_at_ms' => $this->availableAt === null ? null : Timestamp::toMilliseconds($this->availableAt),
            'payload' => $this->payload,
            'metadata' => $this->metadata,
            'tenant' => $this->tenant?->toArray(),
            'idempotency_key' => $this->idempotencyKey,
        ];
    }

    /** @param array<array-key, mixed> $data */
    public static function fromArray(array $data): self
    {
        $keys = ['id', 'handler', 'queue', 'priority', 'available_at_ms', 'payload', 'metadata', 'tenant', 'idempotency_key'];
        if (count($data) !== count($keys) || array_diff($keys, array_keys($data)) !== []) {
            throw new InvalidMessageException('Serialized message has an invalid shape.');
        }
        if (!is_string($data['id']) || !is_string($data['handler']) || !is_string($data['queue']) || !is_int($data['priority'])
            || !is_array($data['payload']) || !is_array($data['metadata'])
            || ($data['available_at_ms'] !== null && !is_int($data['available_at_ms']))
            || ($data['tenant'] !== null && !is_array($data['tenant']))
            || ($data['idempotency_key'] !== null && !is_string($data['idempotency_key']))) {
            throw new InvalidMessageException('Serialized message contains invalid field types.');
        }

        return new self(
            $data['handler'],
            $data['payload'],
            $data['queue'],
            $data['priority'],
            $data['available_at_ms'] === null ? null : Timestamp::fromMilliseconds($data['available_at_ms']),
            $data['metadata'],
            $data['tenant'] === null ? null : TenantIdentity::fromArray($data['tenant']),
            $data['idempotency_key'],
            $data['id'],
        );
    }

    private static function newId(): string
    {
        $bytes = random_bytes(16);
        $bytes[6] = chr((ord($bytes[6]) & 0x0f) | 0x40);
        $bytes[8] = chr((ord($bytes[8]) & 0x3f) | 0x80);
        $hex = bin2hex($bytes);

        return substr($hex, 0, 8) . '-' . substr($hex, 8, 4) . '-' . substr($hex, 12, 4) . '-'
            . substr($hex, 16, 4) . '-' . substr($hex, 20, 12);
    }
}
