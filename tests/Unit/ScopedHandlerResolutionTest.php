<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use GouveaTech\Core\Container\Container;
use GouveaTech\Core\Container\Lifetime;
use GouveaTech\Queues\Contract\JobHandlerInterface;
use GouveaTech\Queues\Driver\SyncQueueDriver;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Handler\ContainerHandlerResolver;
use GouveaTech\Queues\Handler\HandlerRegistry;
use GouveaTech\Queues\JobContext;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\Middleware\CoreExecutionMiddleware;
use GouveaTech\Queues\Middleware\JobMiddlewarePipeline;
use GouveaTech\Queues\ProcessingStatus;
use GouveaTech\Queues\QueueProcessor;
use GouveaTech\Queues\Retry\ExponentialRetryPolicy;
use GouveaTech\Queues\Tests\Support\FrozenClock;
use PHPUnit\Framework\TestCase;

final class ScopedHandlerResolutionTest extends TestCase
{
    public function testHandlerServiceIsResolvedInsideItsCoreJobScope(): void
    {
        $container = new Container();
        $clock = new FrozenClock(new \DateTimeImmutable('2026-12-23T12:00:00Z'));
        $handled = new ScopedHandlerState();
        $container->factory('handler.scoped', static function (Container $container) use ($handled): JobHandlerInterface {
            if ($container->currentScope() === null) {
                throw new \LogicException('Scoped handler resolved before the job scope.');
            }
            return new class($handled) implements JobHandlerInterface {
                public function __construct(private readonly ScopedHandlerState $state)
                {
                }

                public function handle(JobContext $context, array $payload): void
                {
                    $this->state->calls++;
                }
            };
        }, Lifetime::SCOPED);
        $registry = new HandlerRegistry(['reports.generate' => 'handler.scoped']);
        $resolver = new ContainerHandlerResolver($container, $registry);
        $driver = new SyncQueueDriver();
        $processor = new QueueProcessor($driver, $resolver, new ExponentialRetryPolicy(),
            new JobMiddlewarePipeline([new CoreExecutionMiddleware($container)]), $clock);
        $driver->enqueue(Envelope::initial(new Message('reports.generate'), $clock->now()));

        $result = $processor->processNext();

        self::assertSame(ProcessingStatus::COMPLETED, $result?->status);
        self::assertSame(1, $handled->calls);
        self::assertSame(0, $container->activeScopeCount());
    }
}

final class ScopedHandlerState
{
    public int $calls = 0;
}
