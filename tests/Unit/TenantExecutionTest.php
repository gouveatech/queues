<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use GouveaTech\Multitenant\DomainName;
use GouveaTech\Multitenant\Tenant;
use GouveaTech\Multitenant\TenantContext;
use GouveaTech\Multitenant\TenantId;
use GouveaTech\Multitenant\TenantRegistryInterface;
use GouveaTech\Multitenant\TenantScope;
use GouveaTech\Queues\Contract\HandlerResolverInterface;
use GouveaTech\Queues\Contract\JobHandlerInterface;
use GouveaTech\Queues\Driver\SyncQueueDriver;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Integration\Multitenant\TenantContextMiddleware;
use GouveaTech\Queues\Exception\TenantContextUnavailableException;
use GouveaTech\Queues\JobContext;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\Middleware\JobMiddlewarePipeline;
use GouveaTech\Queues\QueueProcessor;
use GouveaTech\Queues\Retry\ExponentialRetryPolicy;
use GouveaTech\Queues\Tests\Support\FrozenClock;
use PHPUnit\Framework\TestCase;

final class TenantExecutionTest extends TestCase
{
    public function testTenantIsResolvedBeforeHandlerAndRestoredAfterException(): void
    {
        $tenant = new Tenant(TenantId::fromText('tenant-a'));
        $registry = new class($tenant) implements TenantRegistryInterface {
            public function __construct(private readonly Tenant $tenant)
            {
            }

            public function findById(TenantId $id): ?Tenant
            {
                return $id->equals($this->tenant->id) ? $this->tenant : null;
            }

            public function findByDomain(DomainName $domain): ?Tenant
            {
                return null;
            }
        };
        $scope = new TenantScope();
        $seen = [];
        $handler = new class($scope, $seen) implements JobHandlerInterface {
            /** @param list<string> $seen */
            public function __construct(private readonly TenantScope $scope, private array &$seen)
            {
            }

            public function handle(JobContext $context, array $payload): void
            {
                $active = $this->scope->requireCurrent();
                $this->seen[] = $active->tenantId()->value();
                throw new \RuntimeException('the handler failed after tenant activation');
            }
        };
        $resolver = new class($handler) implements HandlerResolverInterface {
            public function __construct(private readonly JobHandlerInterface $handler)
            {
            }

            public function resolve(string $handler): JobHandlerInterface
            {
                return $this->handler;
            }
        };
        $clock = new FrozenClock(new \DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $processor = new QueueProcessor($driver, $resolver, new ExponentialRetryPolicy(1),
            new JobMiddlewarePipeline([new TenantContextMiddleware($scope, $registry)]), $clock);
        $message = new Message('tenant.process', [], 'default', 0, null, [], new \GouveaTech\Queues\TenantIdentity('text', 'tenant-a'));
        $driver->enqueue(Envelope::initial($message, $clock->now()));

        $processor->processNext();

        self::assertSame(['tenant-a'], $seen);
        self::assertNull($scope->current());
    }

    public function testTenantFreeJobCannotInheritCallerTenantScope(): void
    {
        $tenant = new Tenant(TenantId::fromText('tenant-caller'));
        $registry = new class($tenant) implements TenantRegistryInterface {
            public function __construct(private readonly Tenant $tenant)
            {
            }

            public function findById(TenantId $id): ?Tenant
            {
                return $id->equals($this->tenant->id) ? $this->tenant : null;
            }

            public function findByDomain(DomainName $domain): ?Tenant
            {
                return null;
            }
        };
        $scope = new TenantScope();
        $calls = new TenantCallCounter();
        $handler = new class($calls) implements JobHandlerInterface {
            public function __construct(private readonly TenantCallCounter $calls)
            {
            }

            public function handle(JobContext $context, array $payload): void
            {
                $this->calls->count++;
            }
        };
        $resolver = new class($handler) implements HandlerResolverInterface {
            public function __construct(private readonly JobHandlerInterface $handler)
            {
            }

            public function resolve(string $handler): JobHandlerInterface
            {
                return $this->handler;
            }
        };
        $clock = new FrozenClock(new \DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $processor = new QueueProcessor($driver, $resolver, new ExponentialRetryPolicy(1),
            new JobMiddlewarePipeline([new TenantContextMiddleware($scope, $registry)]), $clock);
        $driver->enqueue(Envelope::initial(new Message('tenant.free_job'), $clock->now()));
        $context = new TenantContext($tenant);

        $scope->run($context, function () use ($processor, $scope): void {
            $processor->processNext();
            self::assertSame('tenant-caller', $scope->requireCurrent()->tenantId()->value());
        });

        self::assertSame(0, $calls->count);
        self::assertNull($scope->current());
        self::assertSame(TenantContextUnavailableException::class, $driver->listFailed()[0]->failure->type);
    }
}

final class TenantCallCounter
{
    public int $count = 0;
}
