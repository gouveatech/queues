<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use DateTimeImmutable;
use GouveaTech\Queues\Codec\EnvelopeCodec;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\InvalidMessageException;
use GouveaTech\Queues\Exception\QueueException;
use GouveaTech\Queues\Lease;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\TenantIdentity;
use GouveaTech\Queues\Validation\JsonData;
use PHPUnit\Framework\TestCase;

/** GT-FRAMEWORK-039: every message the constructor accepts must decode again; everything else is refused up front. */
final class AuditBoundaryTest extends TestCase
{
    public function testDeepestAcceptedPayloadAndMetadataRoundTrip(): void
    {
        $payload = 'leaf';
        for ($depth = 0; $depth < JsonData::MAX_DEPTH; $depth++) {
            $payload = ['child' => $payload];
        }
        $message = new Message('audit.deep', $payload, 'default', 0, null, $payload);
        self::assertSame($payload, $this->roundTrip($message)->payload);
        self::assertSame($payload, $this->roundTrip($message)->metadata);

        $tooDeep = ['child' => $payload];
        $this->assertRefused(static fn () => new Message('audit.deep', $tooDeep));
    }

    public function testLargestAcceptedNodeCountsRoundTripInPayloadAndMetadataTogether(): void
    {
        $payload = array_fill(0, JsonData::MAX_NODES - 1, 1);
        $metadata = array_fill_keys(array_map(static fn (int $i): string => 'k' . $i, range(1, 500)), 1);
        $message = new Message('audit.wide', $payload, 'default', 0, null, $metadata);
        $decoded = $this->roundTrip($message);
        self::assertSame($payload, $decoded->payload);
        self::assertSame($metadata, $decoded->metadata);

        $this->assertRefused(static fn () => new Message('audit.wide', array_fill(0, JsonData::MAX_NODES, 1)));
    }

    public function testLargestAcceptedPayloadBytesRoundTrip(): void
    {
        $text = str_repeat('x', JsonData::MAX_PAYLOAD_BYTES - strlen('{"t":""}'));
        $message = new Message('audit.big', ['t' => $text], 'default', 0, null, ['m' => str_repeat('y', JsonData::MAX_METADATA_BYTES - 8)]);
        self::assertSame($text, $this->roundTrip($message)->payload['t']);
        $this->assertRefused(static fn () => new Message('audit.big', ['t' => $text . 'x']));
    }

    public function testTimestampsOutsideTheStorableRangeAreRefusedAtConstruction(): void
    {
        foreach (['1969-12-31T23:59:59.500Z', '-0001-01-01T00:00:00Z', '@253402300800'] as $date) {
            $value = new DateTimeImmutable($date);
            $this->assertRefused(static fn () => new Message('audit.time', [], 'default', 0, $value));
            $this->assertRefused(static fn () => new Envelope(new Message('audit.time'), $value, new DateTimeImmutable('2026-12-23T12:00:00Z')));
            $this->assertRefused(static fn () => new Envelope(new Message('audit.time'), new DateTimeImmutable('2026-12-23T12:00:00Z'), $value));
        }
        $edge = new Message('audit.time', [], 'default', 0, new DateTimeImmutable('9999-12-31T23:59:59.999Z'));
        self::assertEquals($edge->availableAt, $this->roundTrip($edge)->availableAt);
        $epoch = new Message('audit.time', [], 'default', 0, new DateTimeImmutable('1970-01-01T00:00:00Z'));
        self::assertEquals($epoch->availableAt, $this->roundTrip($epoch)->availableAt);
    }

    public function testHostileStoredEnvelopesAreRefusedWithoutObjectInstantiation(): void
    {
        $codec = new EnvelopeCodec();
        $valid = json_decode($codec->encode(Envelope::initial(new Message('audit.safe'), new DateTimeImmutable('2026-12-23T12:00:00Z'))), true);
        self::assertIsArray($valid);
        $cases = [
            'not json' => 'O:8:"stdClass":0:{}',
            'scalar' => '42',
            'extra key' => json_encode($valid + ['class' => 'stdClass']),
            'object handler' => json_encode(array_replace_recursive($valid, ['message' => ['handler' => 'Foo\\Bar::run']])),
            'negative attempt' => json_encode(array_replace($valid, ['attempt' => -1])),
            'float time' => json_encode(array_replace($valid, ['created_at_ms' => 1.5])),
            'string time' => json_encode(array_replace($valid, ['available_at_ms' => '1766491200000'])),
            'pre-epoch time' => json_encode(array_replace($valid, ['available_at_ms' => -1])),
            'year 10000' => json_encode(array_replace($valid, ['available_at_ms' => 253_402_300_800_000])),
            'bad id' => json_encode(array_replace_recursive($valid, ['message' => ['id' => '../../etc/passwd']])),
            'bad tenant' => json_encode(array_replace_recursive($valid, ['message' => ['tenant' => ['type' => 'class', 'value' => 'x']]])),
            'too deep' => str_repeat('[', 64) . str_repeat(']', 64),
            'oversized' => str_repeat(' ', EnvelopeCodec::MAX_BYTES + 1),
        ];
        foreach ($cases as $label => $json) {
            self::assertIsString($json);
            try {
                $codec->decode($json);
                self::fail('Hostile envelope accepted: ' . $label);
            } catch (InvalidMessageException $failure) {
                self::assertStringNotContainsString('stdClass', $failure->getMessage(), $label);
            }
        }
        $serialized = new Message('audit.safe', ['php' => 'O:8:"stdClass":0:{}']);
        self::assertSame('O:8:"stdClass":0:{}', $this->roundTrip($serialized)->payload['php'], 'serialized PHP stays inert text');
    }

    public function testLeaseTokensAndPayloadsAreNeverExposed(): void
    {
        $token = str_repeat('7', 48);
        $lease = new Lease(Envelope::initial(new Message('audit.secret', ['password' => 'hunter2']), new DateTimeImmutable('2026-12-23T12:00:00Z')),
            $token, new DateTimeImmutable('2026-12-23T12:01:00Z'));
        self::assertStringNotContainsString($token, print_r($lease, true));
        ob_start();
        var_dump($lease);
        self::assertStringNotContainsString($token, (string) ob_get_clean());
        $this->expectException(QueueException::class);
        serialize($lease);
    }

    public function testTenantIdentitiesAreStrictlyTyped(): void
    {
        foreach ([['integer', '01'], ['integer', '-1'], ['integer', '1.0'], ['text', ''], ['text', 'a b'], ['text', '../x'],
            ['text', str_repeat('a', 129)], ['uuid', 'x'], ['Integer', '1']] as [$type, $value]) {
            $this->assertRefused(static fn () => new TenantIdentity($type, $value));
        }
        $this->assertRefused(static fn () => TenantIdentity::fromArray(['type' => 'text', 'value' => 'a', 'extra' => 1]));
        $this->assertRefused(static fn () => TenantIdentity::fromArray(['type' => 'integer', 'value' => 42]));
    }

    private function roundTrip(Message $message): Message
    {
        $codec = new EnvelopeCodec();

        return $codec->decode($codec->encode(Envelope::initial($message, new DateTimeImmutable('2026-12-23T12:00:00Z'))))->message;
    }

    /** @param callable(): mixed $operation */
    private function assertRefused(callable $operation): void
    {
        try {
            $operation();
        } catch (InvalidMessageException) {
            $this->addToAssertionCount(1);

            return;
        }
        self::fail('The value must be refused with InvalidMessageException.');
    }
}
