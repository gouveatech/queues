<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use DateTimeImmutable;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\NonRetryableJobExceptionInterface;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\Retry\ExponentialRetryPolicy;
use GouveaTech\Queues\Tests\Support\FixedJitter;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class RetryPolicyTest extends TestCase
{
    public function testExponentialDelayAndBoundedJitterAreDeterministic(): void
    {
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $policy = new ExponentialRetryPolicy(4, 10, 60, 0.5, new FixedJitter(2));
        $envelope = Envelope::initial(new Message('reports.generate'), $now)->reservedAt($now);

        self::assertSame($now->modify('+12 seconds')->getTimestamp(), $policy->retryAt($envelope, new RuntimeException(), $now)?->getTimestamp());
        self::assertNull($policy->retryAt($envelope->reservedAt($now)->reservedAt($now)->reservedAt($now), new RuntimeException(), $now));
        self::assertNull($policy->retryAt($envelope, new TerminalRetryFailure(), $now));
    }
}

final class TerminalRetryFailure extends RuntimeException implements NonRetryableJobExceptionInterface
{
}
