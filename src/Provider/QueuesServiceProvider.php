<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Provider;

use GouveaTech\Core\Application\Application;
use GouveaTech\Core\Config\ConfigRepository;
use GouveaTech\Core\Container\Container;
use GouveaTech\Core\Provider\ServiceProvider;
use GouveaTech\Queues\Clock\SystemClock;
use GouveaTech\Queues\Contract\ClockInterface;
use GouveaTech\Queues\Contract\HandlerResolverInterface;
use GouveaTech\Queues\Contract\JobMiddlewareInterface;
use GouveaTech\Queues\Contract\QueueDriverInterface;
use GouveaTech\Queues\Contract\QueueEnqueueObserverInterface;
use GouveaTech\Queues\Contract\QueueInterface;
use GouveaTech\Queues\Contract\RetryPolicyInterface;
use GouveaTech\Queues\Dispatcher;
use GouveaTech\Queues\Exception\QueueException;
use GouveaTech\Queues\Handler\ContainerHandlerResolver;
use GouveaTech\Queues\Handler\HandlerRegistry;
use GouveaTech\Queues\Middleware\CoreExecutionMiddleware;
use GouveaTech\Queues\Middleware\JobMiddlewarePipeline;
use GouveaTech\Queues\QueueProcessor;
use GouveaTech\Queues\Retry\ExponentialRetryPolicy;

/** Registers explicit handlers, a queue driver, and Core job-scope execution. */
final class QueuesServiceProvider implements ServiceProvider
{
    private readonly HandlerRegistry $handlers;
    private readonly ClockInterface $clock;
    private readonly RetryPolicyInterface $retryPolicy;
    /** @var list<JobMiddlewareInterface> */
    private readonly array $middleware;

    /**
     * @param array<array-key, mixed> $handlers
     * @param array<array-key, mixed> $middleware
     */
    public function __construct(
        private readonly QueueDriverInterface $driver,
        array $handlers,
        ?RetryPolicyInterface $retryPolicy = null,
        ?ClockInterface $clock = null,
        array $middleware = [],
        private readonly ?QueueEnqueueObserverInterface $observer = null,
        private readonly int $leaseSeconds = 60,
    ) {
        $this->handlers = new HandlerRegistry($handlers);
        $this->clock = $clock ?? new SystemClock();
        $this->retryPolicy = $retryPolicy ?? new ExponentialRetryPolicy();
        $validatedMiddleware = [];
        foreach ($middleware as $item) {
            if (!$item instanceof JobMiddlewareInterface) {
                throw new QueueException('Every queue middleware must implement JobMiddlewareInterface.');
            }
            $validatedMiddleware[] = $item;
        }
        $this->middleware = $validatedMiddleware;
        if ($leaseSeconds < 1 || $leaseSeconds > 86_400) {
            throw new QueueException('Queue lease duration must be between 1 second and 24 hours.');
        }
    }

    public function id(): string
    {
        return 'gouveatech.queues';
    }

    /** @return list<string> */
    public function dependencies(): array
    {
        return [];
    }

    public function register(Container $container, ConfigRepository $configuration): void
    {
        $services = [QueueDriverInterface::class, HandlerRegistry::class, ClockInterface::class, RetryPolicyInterface::class,
            HandlerResolverInterface::class, JobMiddlewarePipeline::class, QueueProcessor::class, Dispatcher::class, QueueInterface::class];
        if ($this->observer !== null) {
            $services[] = QueueEnqueueObserverInterface::class;
        }
        foreach ($services as $service) {
            if ($container->has($service)) {
                throw new QueueException('The Core container already has a registration for a Queues service.');
            }
        }
        $container->instance(QueueDriverInterface::class, $this->driver);
        $container->instance(HandlerRegistry::class, $this->handlers);
        $container->instance(ClockInterface::class, $this->clock);
        $container->instance(RetryPolicyInterface::class, $this->retryPolicy);
        $resolver = new ContainerHandlerResolver($container, $this->handlers);
        $container->instance(HandlerResolverInterface::class, $resolver);
        $pipeline = [new CoreExecutionMiddleware($container)];
        foreach ($this->middleware as $middleware) {
            $pipeline[] = $middleware;
        }
        $jobPipeline = new JobMiddlewarePipeline($pipeline);
        $container->instance(JobMiddlewarePipeline::class, $jobPipeline);
        if ($this->observer !== null) {
            $container->instance(QueueEnqueueObserverInterface::class, $this->observer);
        }
        $container->instance(QueueProcessor::class, new QueueProcessor(
            $this->driver,
            $resolver,
            $this->retryPolicy,
            $jobPipeline,
            $this->clock,
            $this->leaseSeconds,
        ));
        $processor = $container->get(QueueProcessor::class);
        if (!$processor instanceof QueueProcessor) {
            throw new QueueException('Queue processor registration failed.');
        }
        $container->instance(Dispatcher::class, new Dispatcher($this->driver, $processor, $this->clock, $this->observer));
        $container->alias(QueueInterface::class, Dispatcher::class);
    }

    public function boot(Application $application): void
    {
    }

    public function shutdown(Application $application): void
    {
    }
}
