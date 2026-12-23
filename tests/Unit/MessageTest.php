<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use DateTimeImmutable;
use GouveaTech\Queues\Codec\EnvelopeCodec;
use GouveaTech\Queues\Exception\InvalidMessageException;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\TenantIdentity;
use GouveaTech\Queues\Timestamp;
use PHPUnit\Framework\TestCase;

final class MessageTest extends TestCase
{
    public function testMessageRoundTripsThroughValidatedJsonEnvelope(): void
    {
        $message = new Message('orders.reconcile', ['order' => 42, 'options' => ['notify' => true]], 'critical', 9,
            new DateTimeImmutable('2026-12-23T12:00:01.123Z'), ['trace' => 'trace-123'], new TenantIdentity('integer', '42'), 'order:42');
        $envelope = Envelope::initial($message, new DateTimeImmutable('2026-12-23T12:00:00.000Z'));
        $decoded = (new EnvelopeCodec())->decode((new EnvelopeCodec())->encode($envelope));

        self::assertSame($message->id, $decoded->message->id);
        self::assertSame($message->payload, $decoded->message->payload);
        self::assertSame('integer', $decoded->message->tenant?->type);
        self::assertSame(Timestamp::toMilliseconds(new DateTimeImmutable('2026-12-23T12:00:01.123Z')),
            Timestamp::toMilliseconds($decoded->message->availableAt ?? new DateTimeImmutable('@0')));
    }

    public function testObjectsAreRejectedInsteadOfBeingSerialized(): void
    {
        $this->expectException(InvalidMessageException::class);
        new Message('safe.handler', ['object' => new \stdClass()]);
    }

    public function testPayloadAndMetadataLimitsAreEnforced(): void
    {
        $this->expectException(InvalidMessageException::class);
        new Message('safe.handler', ['text' => str_repeat('x', 70_000)]);
    }

    public function testPayloadNestingLimitIsEnforced(): void
    {
        $nested = 'leaf';
        for ($depth = 0; $depth < 20; $depth++) {
            $nested = ['child' => $nested];
        }
        $this->expectException(InvalidMessageException::class);
        new Message('safe.handler', ['nested' => $nested]);
    }

    public function testUnknownOrMissingSerializedFieldsAreRejected(): void
    {
        $data = (new Message('safe.handler'))->toArray();
        $data['class'] = \stdClass::class;
        $this->expectException(InvalidMessageException::class);
        Message::fromArray($data);
    }
}
