<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Middleware;

use Closure;
use GouveaTech\Core\Container\Container;
use GouveaTech\Core\Lifecycle\WorkUnitType;
use GouveaTech\Queues\Contract\JobMiddlewareInterface;
use GouveaTech\Queues\JobContext;

/** Runs each handler in a Core job ExecutionScope that is closed on every exit path. */
final class CoreExecutionMiddleware implements JobMiddlewareInterface
{
    public function __construct(private readonly Container $container)
    {
    }

    public function process(JobContext $context, Closure $next): void
    {
        $this->container->runInScope(
            WorkUnitType::JOB,
            static function ($scope) use ($context, $next): void {
                $scope->store('gouveatech.queues.job_context', $context);
                $next();
            },
            'queue:' . $context->messageId(),
        );
    }
}
