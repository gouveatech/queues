<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use Fiber;
use GouveaTech\Core\Container\Container;
use GouveaTech\Queues\Contract\HandlerResolverInterface;
use GouveaTech\Queues\Contract\JobHandlerInterface;
use GouveaTech\Queues\Contract\QueueDriverInterface;
use GouveaTech\Queues\Driver\SyncQueueDriver;
use GouveaTech\Queues\DriverMode;
use GouveaTech\Queues\EnqueueResult;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\FailureRecord;
use GouveaTech\Queues\Exception\NonRetryableJobExceptionInterface;
use GouveaTech\Queues\Exception\QueueException;
use GouveaTech\Queues\Exception\QueueDriverException;
use GouveaTech\Queues\Exception\UnclassifiedJobFailureException;
use GouveaTech\Queues\FailedMessage;
use GouveaTech\Queues\Lease;
use GouveaTech\Queues\Middleware\CoreExecutionMiddleware;
use GouveaTech\Queues\Middleware\JobMiddlewarePipeline;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\ProcessingStatus;
use GouveaTech\Queues\QueueProcessor;
use GouveaTech\Queues\Retry\ExponentialRetryPolicy;
use GouveaTech\Queues\Tests\Support\FixedJitter;
use GouveaTech\Queues\Tests\Support\FrozenClock;
use PHPUnit\Framework\TestCase;

final class QueueProcessorTest extends TestCase
{
    public function testHandlerFailureSchedulesRetryThenAcknowledgesSuccess(): void
    {
        $clock = new FrozenClock(new \DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $state = new QueueHandlerState();
        $handler = new class($state) implements JobHandlerInterface {
            public function __construct(private readonly QueueHandlerState $state)
            {
            }

            public function handle(\GouveaTech\Queues\JobContext $context, array $payload): void
            {
                $this->state->attempts++;
                if ($this->state->attempts === 1) {
                    throw new \RuntimeException('private exception message');
                }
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
        $container = new Container();
        $processor = new QueueProcessor($driver, $resolver, new ExponentialRetryPolicy(3, 0, 0, 0, new FixedJitter()),
            new JobMiddlewarePipeline([new CoreExecutionMiddleware($container)]), $clock);
        $message = new Message('orders.handle');
        $driver->enqueue(Envelope::initial($message, $clock->now()));

        $failed = $processor->processNext();
        self::assertNotNull($failed);
        self::assertSame(ProcessingStatus::RETRY_SCHEDULED, $failed->status);
        self::assertSame(1, $failed->attempt);
        self::assertSame(0, $container->activeScopeCount());
        $completed = $processor->processNext();
        self::assertNotNull($completed);
        self::assertSame(ProcessingStatus::COMPLETED, $completed->status);
        self::assertSame(2, $completed->attempt);
        self::assertSame([], $driver->listFailed());
    }

    public function testNonRetryableFailureIsRecordedWithoutPrivateExceptionMessage(): void
    {
        $clock = new FrozenClock(new \DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $handler = new class implements JobHandlerInterface {
            public function handle(\GouveaTech\Queues\JobContext $context, array $payload): void
            {
                throw new class('secret value must not be recorded') extends QueueException implements NonRetryableJobExceptionInterface {
                };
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
        $processor = new QueueProcessor($driver, $resolver, new ExponentialRetryPolicy(), new JobMiddlewarePipeline([]), $clock);
        $message = new Message('orders.handle');
        $driver->enqueue(Envelope::initial($message, $clock->now()));

        $result = $processor->processNext();
        self::assertSame(ProcessingStatus::DEAD_LETTERED, $result?->status);
        self::assertSame(1, count($driver->listFailed()));
        self::assertSame(UnclassifiedJobFailureException::class, $driver->listFailed()[0]->failure->type);
        self::assertStringNotContainsString('secret value', json_encode($driver->listFailed(), JSON_THROW_ON_ERROR));
    }

    public function testCoreExecutionScopesAreIsolatedAcrossFibersAndClosedAfterHandlerExit(): void
    {
        $clock = new FrozenClock(new \DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $container = new Container();
        $observed = new ObservedJobs();
        $handler = new class($container, $observed) implements JobHandlerInterface {
            public function __construct(private readonly Container $container, private readonly ObservedJobs $observed)
            {
            }

            public function handle(\GouveaTech\Queues\JobContext $context, array $payload): void
            {
                $scope = $this->container->currentScope();
                if ($scope === null) {
                    throw new QueueException('Missing job scope.');
                }
                $stored = $scope->get('gouveatech.queues.job_context');
                if (!$stored instanceof \GouveaTech\Queues\JobContext) {
                    throw new QueueException('Job context was not stored in its execution scope.');
                }
                $this->observed->items[$context->messageId()] = $stored->messageId();
                Fiber::suspend($context->messageId());
                if ($this->container->currentScope() !== $scope) {
                    throw new QueueException('Fiber execution scope was not restored.');
                }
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
        $processor = new QueueProcessor($driver, $resolver, new ExponentialRetryPolicy(),
            new JobMiddlewarePipeline([new CoreExecutionMiddleware($container)]), $clock);
        $first = new Message('fiber.handle', ['n' => 1]);
        $second = new Message('fiber.handle', ['n' => 2]);
        $driver->enqueue(Envelope::initial($first, $clock->now()));
        $driver->enqueue(Envelope::initial($second, $clock->now()));
        $one = new Fiber(static fn (): mixed => $processor->processNext());
        $two = new Fiber(static fn (): mixed => $processor->processNext());

        self::assertIsString($one->start());
        self::assertIsString($two->start());
        self::assertCount(2, $observed->items);
        self::assertSame(2, $container->activeScopeCount());
        $one->resume();
        $two->resume();
        self::assertTrue($one->isTerminated());
        self::assertTrue($two->isTerminated());
        self::assertSame(0, $container->activeScopeCount());
    }

    public function testTenantMessageFailsClosedWithoutTenantExecutionMiddleware(): void
    {
        $clock = new FrozenClock(new \DateTimeImmutable('2026-12-23T12:00:00Z'));
        $driver = new SyncQueueDriver();
        $handler = new class implements JobHandlerInterface {
            public function handle(\GouveaTech\Queues\JobContext $context, array $payload): void
            {
            }
        };
        $resolver = new class($handler) implements HandlerResolverInterface {
            public function __construct(private readonly JobHandlerInterface $handler)
            {
            }
            public function resolve(string $handler): JobHandlerInterface { return $this->handler; }
        };
        $processor = new QueueProcessor($driver, $resolver, new ExponentialRetryPolicy(), new JobMiddlewarePipeline([]), $clock);
        $tenantMessage = new Message('orders.handle', [], 'default', 0, null, [], new \GouveaTech\Queues\TenantIdentity('text', 'tenant-a'));
        $driver->enqueue(Envelope::initial($tenantMessage, $clock->now()));

        $result = $processor->processNext();
        self::assertSame(ProcessingStatus::DEAD_LETTERED, $result?->status);
        self::assertSame(1, count($driver->listFailed()));
    }

    public function testInfrastructureRecoveryFailurePropagatesWithoutRunningAHandler(): void
    {
        $driver = new class implements QueueDriverInterface {
            public function mode(): DriverMode { return DriverMode::PERSISTENT; }
            public function enqueue(Envelope $envelope): EnqueueResult { return new EnqueueResult($envelope->message->id, false); }
            public function reserve(string $queue, string $ownerToken, \DateTimeImmutable $now, \DateTimeImmutable $leaseUntil, ?string $messageId = null): ?Lease { return null; }
            public function acknowledge(Lease $lease, \DateTimeImmutable $now): void { }
            public function renew(Lease $lease, \DateTimeImmutable $leaseUntil, \DateTimeImmutable $now): Lease { return $lease; }
            public function release(Lease $lease, \DateTimeImmutable $availableAt, FailureRecord $failure, \DateTimeImmutable $now): void { }
            public function fail(Lease $lease, FailureRecord $failure, \DateTimeImmutable $now): void { }
            public function recoverExpired(\DateTimeImmutable $now, int $maxAttempts): int { throw new QueueDriverException('store unavailable'); }
            public function listFailed(string $queue = 'default', int $limit = 100): array { return []; }
            public function retryFailed(string $messageId, \DateTimeImmutable $availableAt, string $queue = 'default'): bool { return false; }
        };
        $resolver = new class implements HandlerResolverInterface {
            public function resolve(string $handler): JobHandlerInterface
            {
                throw new QueueException('Handler should not be resolved before driver recovery.');
            }
        };
        $processor = new QueueProcessor($driver, $resolver, new ExponentialRetryPolicy(), new JobMiddlewarePipeline([]),
            new FrozenClock(new \DateTimeImmutable('2026-12-23T12:00:00Z')));

        $this->expectException(QueueDriverException::class);
        $processor->processNext();
    }
}

final class QueueHandlerState
{
    public int $attempts = 0;
}

final class ObservedJobs
{
    /** @var array<string, string> */
    public array $items = [];
}
