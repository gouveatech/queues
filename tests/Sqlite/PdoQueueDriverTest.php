<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Sqlite;

use DateTimeImmutable;
use GouveaTech\Queues\Driver\PdoQueueDriver;
use GouveaTech\Queues\Driver\PdoQueueSchema;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\InvalidMessageException;
use GouveaTech\Queues\Exception\LeaseOwnershipException;
use GouveaTech\Queues\Message;
use PDO;
use PHPUnit\Framework\TestCase;

final class PdoQueueDriverTest extends TestCase
{
    private PDO $pdo;
    private PdoQueueDriver $driver;
    private string $prefix;

    protected function setUp(): void
    {
        $this->pdo = new PDO('sqlite::memory:', options: [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
        $this->prefix = 'gtq_' . substr(bin2hex(random_bytes(6)), 0, 8) . '_';
        PdoQueueSchema::install($this->pdo, $this->prefix);
        $this->driver = new PdoQueueDriver($this->pdo, $this->prefix);
    }

    public function testPdoSchedulePriorityIdempotencyAndLeaseOwnership(): void
    {
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $low = new Message('billing.invoice', ['n' => 1], 'billing', 1, null, [], null, 'invoice-1');
        $dupe = new Message('billing.invoice', ['n' => 2], 'billing', 9, null, [], null, 'invoice-1');
        $high = new Message('billing.invoice', ['n' => 3], 'billing', 9);
        $future = new Message('billing.invoice', ['n' => 4], 'billing', 9, $now->modify('+10 seconds'));
        $this->driver->enqueue(Envelope::initial($low, $now));
        self::assertTrue($this->driver->enqueue(Envelope::initial($dupe, $now))->duplicate);
        $this->driver->enqueue(Envelope::initial($high, $now));
        $this->driver->enqueue(Envelope::initial($future, $now));

        $lease = $this->driver->reserve('billing', str_repeat('a', 48), $now, $now->modify('+1 minute'));
        self::assertSame($high->id, $lease?->envelope->message->id);
        $wrong = new \GouveaTech\Queues\Lease($lease->envelope, str_repeat('b', 48), $lease->expiresAt);
        try {
            $this->driver->acknowledge($wrong, $now);
            self::fail('A wrong lease token must not acknowledge a message.');
        } catch (LeaseOwnershipException) {
            $this->driver->acknowledge($lease, $now);
        }
        $scheduled = $this->driver->reserve('billing', str_repeat('c', 48), $now, $now->modify('+1 minute'));
        self::assertSame($low->id, $scheduled?->envelope->message->id);
        self::assertNull($this->driver->reserve('billing', str_repeat('d', 48), $now, $now->modify('+1 minute')));
    }

    public function testPdoExpiredLeasesRetryThenDeadLetterAndResetOnManualRetry(): void
    {
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $message = new Message('imports.run', [], 'imports');
        $this->driver->enqueue(Envelope::initial($message, $now));
        $this->driver->reserve('imports', str_repeat('a', 48), $now, $now->modify('+1 second'));
        self::assertSame(1, $this->driver->recoverExpired($now->modify('+1 second'), 2));
        $second = $this->driver->reserve('imports', str_repeat('b', 48), $now->modify('+1 second'), $now->modify('+2 seconds'));
        self::assertSame(2, $second?->envelope->attempt);
        self::assertSame(1, $this->driver->recoverExpired($now->modify('+2 seconds'), 2));
        self::assertSame(1, count($this->driver->listFailed('imports')));
        self::assertTrue($this->driver->retryFailed($message->id, $now, 'imports'));
        self::assertSame(1, $this->driver->reserve('imports', str_repeat('c', 48), $now, $now->modify('+1 minute'))?->envelope->attempt);
    }

    public function testMalformedStoredEnvelopeIsQuarantinedWithoutProcessingIt(): void
    {
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $message = new Message('imports.run');
        $this->driver->enqueue(Envelope::initial($message, $now));
        $statement = $this->pdo->prepare('UPDATE "' . $this->prefix . 'messages" SET payload = :payload WHERE message_id = :id');
        $statement->execute(['payload' => '{}', 'id' => $message->id]);

        self::assertNull($this->driver->reserve('default', str_repeat('a', 48), $now, $now->modify('+1 minute')));
        $status = $this->pdo->prepare('SELECT status, failure_type FROM "' . $this->prefix . 'messages" WHERE message_id = :id');
        $status->execute(['id' => $message->id]);
        self::assertSame(['status' => PdoQueueDriver::STATUS_INVALID, 'failure_type' => InvalidMessageException::class],
            $status->fetch(PDO::FETCH_ASSOC));
    }
}
