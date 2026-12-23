<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateTimeImmutable;
use GouveaTech\Queues\Exception\InvalidMessageException;

/** Validated delivery data persisted by queue drivers. */
final class Envelope
{
    public function __construct(
        public readonly Message $message,
        public readonly DateTimeImmutable $createdAt,
        public readonly DateTimeImmutable $availableAt,
        public readonly int $attempt = 0,
    ) {
        if ($attempt < 0 || $attempt > 1_000_000) {
            throw new InvalidMessageException('Envelope attempt count is outside the supported range.');
        }
        Timestamp::toMilliseconds($createdAt);
        Timestamp::toMilliseconds($availableAt);
    }

    public static function initial(Message $message, DateTimeImmutable $createdAt): self
    {
        return new self($message, $createdAt, $message->availableAt ?? $createdAt, 0);
    }

    public function reservedAt(DateTimeImmutable $now): self
    {
        return new self($this->message, $this->createdAt, $this->availableAt, $this->attempt + 1);
    }

    public function rescheduled(DateTimeImmutable $availableAt, int $attempt): self
    {
        return new self($this->message, $this->createdAt, $availableAt, $attempt);
    }

    /** @return array<string, mixed> */
    public function toArray(): array
    {
        return [
            'message' => $this->message->toArray(),
            'created_at_ms' => Timestamp::toMilliseconds($this->createdAt),
            'available_at_ms' => Timestamp::toMilliseconds($this->availableAt),
            'attempt' => $this->attempt,
        ];
    }

    /** @param array<array-key, mixed> $data */
    public static function fromArray(array $data): self
    {
        $keys = ['message', 'created_at_ms', 'available_at_ms', 'attempt'];
        if (count($data) !== count($keys) || array_diff($keys, array_keys($data)) !== []) {
            throw new InvalidMessageException('Serialized envelope has an invalid shape.');
        }
        if (!is_array($data['message']) || !is_int($data['created_at_ms']) || !is_int($data['available_at_ms']) || !is_int($data['attempt'])) {
            throw new InvalidMessageException('Serialized envelope contains invalid field types.');
        }

        return new self(
            Message::fromArray($data['message']),
            Timestamp::fromMilliseconds($data['created_at_ms']),
            Timestamp::fromMilliseconds($data['available_at_ms']),
            $data['attempt'],
        );
    }
}
