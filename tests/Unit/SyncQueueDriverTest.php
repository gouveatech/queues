<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use DateTimeImmutable;
use GouveaTech\Queues\Driver\SyncQueueDriver;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\LeaseOwnershipException;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\TenantIdentity;
use PHPUnit\Framework\TestCase;

final class SyncQueueDriverTest extends TestCase
{
    public function testPrioritySchedulingAndIdempotency(): void
    {
        $driver = new SyncQueueDriver();
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $later = $now->modify('+5 seconds');
        $first = new Message('orders.handle', ['n' => 1], 'default', 1, null, [], null, 'same-key');
        $duplicate = new Message('orders.handle', ['n' => 2], 'default', 8, null, [], null, 'same-key');
        $high = new Message('orders.handle', ['n' => 3], 'default', 9);
        $scheduled = new Message('orders.handle', ['n' => 4], 'default', 9, $later);
        $driver->enqueue(Envelope::initial($first, $now));
        $second = $driver->enqueue(Envelope::initial($duplicate, $now));
        $driver->enqueue(Envelope::initial($high, $now));
        $driver->enqueue(Envelope::initial($scheduled, $now));

        self::assertTrue($second->duplicate);
        self::assertSame($first->id, $second->messageId);
        $lease = $driver->reserve('default', str_repeat('a', 48), $now, $now->modify('+1 minute'));
        self::assertSame($high->id, $lease?->envelope->message->id);
        self::assertNull($driver->reserve('other', str_repeat('b', 48), $now, $now->modify('+1 minute')));
        $driver->acknowledge($lease, $now);
        $next = $driver->reserve('default', str_repeat('c', 48), $now, $now->modify('+1 minute'));
        self::assertSame($first->id, $next?->envelope->message->id);
        $driver->acknowledge($next, $now);
        self::assertNull($driver->reserve('default', str_repeat('d', 48), $now, $now->modify('+1 minute')));
        self::assertSame($scheduled->id, $driver->reserve('default', str_repeat('e', 48), $later, $later->modify('+1 minute'))?->envelope->message->id);
    }

    public function testExpiredLeaseCanBeRecoveredAndWrongOwnerCannotAcknowledge(): void
    {
        $driver = new SyncQueueDriver();
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $message = new Message('orders.handle');
        $driver->enqueue(Envelope::initial($message, $now));
        $lease = $driver->reserve('default', str_repeat('a', 48), $now, $now->modify('+1 second'));
        self::assertNotNull($lease);
        $wrongLease = new \GouveaTech\Queues\Lease($lease->envelope, str_repeat('b', 48), $lease->expiresAt);
        try {
            $driver->acknowledge($wrongLease, $now);
            self::fail('A different owner must not acknowledge the delivery.');
        } catch (LeaseOwnershipException) {
            self::assertSame(1, $driver->recoverExpired($now->modify('+1 second'), 3));
        }
        $recovered = $driver->reserve('default', str_repeat('c', 48), $now->modify('+1 second'), $now->modify('+1 minute'));
        self::assertSame(2, $recovered?->envelope->attempt);
    }

    public function testExpiredLeaseAtAttemptLimitMovesToFailedQueueAndCanBeRetried(): void
    {
        $driver = new SyncQueueDriver();
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $message = new Message('orders.handle', [], 'emails');
        $driver->enqueue(Envelope::initial($message, $now));
        $driver->reserve('emails', str_repeat('a', 48), $now, $now->modify('+1 second'));
        self::assertSame(1, $driver->recoverExpired($now->modify('+1 second'), 1));
        self::assertSame(1, count($driver->listFailed('emails')));
        self::assertFalse($driver->retryFailed($message->id, $now, 'default'));
        self::assertTrue($driver->retryFailed($message->id, $now, 'emails'));
        $retry = $driver->reserve('emails', str_repeat('b', 48), $now, $now->modify('+1 minute'));
        self::assertSame(1, $retry?->envelope->attempt);
    }

    public function testIdempotencyIsScopedToTheTypedTenantIdentity(): void
    {
        $driver = new SyncQueueDriver();
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $integerTenant = new Message('tenant.reconcile', [], 'shared', 0, null, [], new TenantIdentity('integer', '42'), 'same-key');
        $textTenant = new Message('tenant.reconcile', [], 'shared', 0, null, [], new TenantIdentity('text', '42'), 'same-key');
        $integerDuplicate = new Message('tenant.reconcile', [], 'shared', 0, null, [], new TenantIdentity('integer', '42'), 'same-key');

        self::assertFalse($driver->enqueue(Envelope::initial($integerTenant, $now))->duplicate);
        self::assertFalse($driver->enqueue(Envelope::initial($textTenant, $now))->duplicate);
        self::assertTrue($driver->enqueue(Envelope::initial($integerDuplicate, $now))->duplicate);
    }
}
