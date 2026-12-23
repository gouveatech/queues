<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use Closure;
use DateTimeImmutable;
use Fiber;
use GouveaTech\Multitenant\DomainName;
use GouveaTech\Multitenant\Tenant;
use GouveaTech\Multitenant\TenantId;
use GouveaTech\Multitenant\TenantRegistryInterface;
use GouveaTech\Multitenant\TenantScope;
use GouveaTech\Queues\Contract\HandlerResolverInterface;
use GouveaTech\Queues\Contract\JobHandlerInterface;
use GouveaTech\Queues\Driver\SyncQueueDriver;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\LeaseOwnershipException;
use GouveaTech\Queues\Exception\QueueException;
use GouveaTech\Queues\Integration\Multitenant\TenantContextMiddleware;
use GouveaTech\Queues\JobContext;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\Middleware\JobMiddlewarePipeline;
use GouveaTech\Queues\ProcessingStatus;
use GouveaTech\Queues\QueueProcessor;
use GouveaTech\Queues\Retry\ExponentialRetryPolicy;
use GouveaTech\Queues\Tests\Support\FrozenClock;
use GouveaTech\Queues\TenantIdentity;
use PHPUnit\Framework\TestCase;

/** GT-FRAMEWORK-039: lease renewal through the processor and tenant isolation across jobs and Fibers. */
final class ProcessorAuditTest extends TestCase
{
    public function testLongHandlerRenewsItsLeaseAndIsNotDeliveredTwice(): void
    {
        $clock = new FrozenClock(new DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $processor = new QueueProcessor($driver, $this->resolver(function (JobContext $context) use ($clock, $driver): void {
            for ($step = 0; $step < 3; $step++) {
                $clock->advance('+8 seconds');
                $deadline = $context->renewLease(10);
                self::assertEquals($clock->now()->modify('+10 seconds'), $deadline);
                self::assertSame(0, $driver->recoverExpired($clock->now()->modify('+9 seconds'), 5), 'a renewed lease is not recovered');
            }
        }), new ExponentialRetryPolicy(), new JobMiddlewarePipeline([]), $clock, 10);
        $driver->enqueue(Envelope::initial(new Message('audit.long'), $clock->now()));

        $result = $processor->processNext();

        self::assertSame(ProcessingStatus::COMPLETED, $result?->status, 'acknowledged 24 s after a 10 s lease was taken');
        self::assertNull($processor->processNext());
    }

    public function testHandlerThatOutlivesItsLeaseIsTold(): void
    {
        $clock = new FrozenClock(new DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $seen = new \ArrayObject();
        $processor = new QueueProcessor($driver, $this->resolver(function (JobContext $context) use ($clock, $driver, $seen): void {
            if ($context->attempt() > 1) {
                return;
            }
            $clock->advance('+11 seconds');
            $driver->recoverExpired($clock->now(), 5);
            try {
                $context->renewLease(10);
            } catch (LeaseOwnershipException) {
                $seen->append('lost');
            }
        }), new ExponentialRetryPolicy(), new JobMiddlewarePipeline([]), $clock, 10);
        $driver->enqueue(Envelope::initial(new Message('audit.long'), $clock->now()));

        try {
            $processor->processNext();
            self::fail('The acknowledgement of a lost lease must be refused.');
        } catch (LeaseOwnershipException) {
            self::assertSame(['lost'], $seen->getArrayCopy());
        }
        $redelivered = $processor->processNext();
        self::assertSame(2, $redelivered?->attempt, 'at-least-once: the job runs again');
    }

    public function testContextWithoutProcessorCannotRenew(): void
    {
        $context = new JobContext(Envelope::initial(new Message('audit.job'), new DateTimeImmutable('2026-12-23T12:00:00Z')));
        $this->expectException(QueueException::class);
        $context->renewLease(10);
    }

    public function testSequentialJobsOfDifferentTenantsNeverLeakContext(): void
    {
        [$scope, $registry] = $this->tenants(['tenant-a', 'tenant-b']);
        $seen = new \ArrayObject();
        $clock = new FrozenClock(new DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $processor = new QueueProcessor($driver, $this->resolver(function (JobContext $context) use ($scope, $seen): void {
            $seen->append(($scope->current()?->tenantId()->value() ?? 'none') . '/' . ($context->tenant()->value ?? 'none'));
        }), new ExponentialRetryPolicy(1), new JobMiddlewarePipeline([new TenantContextMiddleware($scope, $registry)]), $clock);
        foreach (['tenant-a', null, 'tenant-b', 'tenant-unknown', 'tenant-a'] as $index => $tenant) {
            $driver->enqueue(Envelope::initial(new Message('audit.tenant', [], 'default', 9 - $index, null, [], $tenant === null ? null
                : new TenantIdentity('text', $tenant)), $clock->now()));
        }
        $statuses = [];
        while (($result = $processor->processNext()) !== null) {
            $statuses[] = $result->status;
            self::assertNull($scope->current(), 'no tenant stays active between jobs');
        }

        self::assertSame(['tenant-a/tenant-a', 'none/none', 'tenant-b/tenant-b', 'tenant-a/tenant-a'], $seen->getArrayCopy());
        self::assertSame(ProcessingStatus::DEAD_LETTERED, $statuses[3], 'an unknown tenant fails closed before the handler runs');
    }

    public function testInterleavedFibersKeepTheirOwnTenant(): void
    {
        [$scope, $registry] = $this->tenants(['tenant-a', 'tenant-b']);
        $seen = new \ArrayObject();
        $clock = new FrozenClock(new DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $processor = new QueueProcessor($driver, $this->resolver(function (JobContext $context) use ($scope, $seen): void {
            $seen->append('start ' . $scope->requireCurrent()->tenantId()->value());
            Fiber::suspend();
            $seen->append('resume ' . $scope->requireCurrent()->tenantId()->value());
        }), new ExponentialRetryPolicy(1), new JobMiddlewarePipeline([new TenantContextMiddleware($scope, $registry)]), $clock);
        $a = new Message('audit.tenant', [], 'default', 0, null, [], new TenantIdentity('text', 'tenant-a'));
        $b = new Message('audit.tenant', [], 'default', 0, null, [], new TenantIdentity('text', 'tenant-b'));
        $driver->enqueue(Envelope::initial($a, $clock->now()));
        $driver->enqueue(Envelope::initial($b, $clock->now()));

        $fiberA = new Fiber(fn () => $processor->processNext('default', $a->id));
        $fiberB = new Fiber(fn () => $processor->processNext('default', $b->id));
        $fiberA->start();
        $fiberB->start();
        self::assertNull($scope->current(), 'the caller fiber sees no tenant');
        $fiberA->resume();
        $fiberB->resume();

        self::assertSame(['start tenant-a', 'start tenant-b', 'resume tenant-a', 'resume tenant-b'], $seen->getArrayCopy());
        foreach ([$fiberA, $fiberB] as $fiber) {
            $result = $fiber->getReturn();
            self::assertInstanceOf(\GouveaTech\Queues\ProcessingResult::class, $result);
            self::assertSame(ProcessingStatus::COMPLETED, $result->status);
        }
    }

    /**
     * @param list<string> $ids
     * @return array{0: TenantScope, 1: TenantRegistryInterface}
     */
    private function tenants(array $ids): array
    {
        $registry = new class($ids) implements TenantRegistryInterface {
            /** @param list<string> $ids */
            public function __construct(private readonly array $ids)
            {
            }

            public function findById(TenantId $id): ?Tenant
            {
                return in_array($id->value(), $this->ids, true) ? new Tenant($id) : null;
            }

            public function findByDomain(DomainName $domain): ?Tenant
            {
                return null;
            }
        };

        return [new TenantScope(), $registry];
    }

    /** @param Closure(JobContext): void $body */
    private function resolver(Closure $body): HandlerResolverInterface
    {
        $handler = new class($body) implements JobHandlerInterface {
            /** @param Closure(JobContext): void $body */
            public function __construct(private readonly Closure $body)
            {
            }

            public function handle(JobContext $context, array $payload): void
            {
                ($this->body)($context);
            }
        };

        return new class($handler) implements HandlerResolverInterface {
            public function __construct(private readonly JobHandlerInterface $handler)
            {
            }

            public function resolve(string $handler): JobHandlerInterface
            {
                return $this->handler;
            }
        };
    }
}
