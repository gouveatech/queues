<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Middleware;

use Closure;
use GouveaTech\Queues\Contract\JobMiddlewareInterface;
use GouveaTech\Queues\Contract\TenantExecutionMiddlewareInterface;
use GouveaTech\Queues\Exception\HandlerResolutionException;
use GouveaTech\Queues\Exception\TenantContextUnavailableException;
use GouveaTech\Queues\JobContext;

final class JobMiddlewarePipeline
{
    /** @var list<JobMiddlewareInterface> */
    private readonly array $middleware;

    /** @param array<array-key, mixed> $middleware */
    public function __construct(array $middleware)
    {
        $validated = [];
        foreach ($middleware as $item) {
            if (!$item instanceof JobMiddlewareInterface) {
                throw new HandlerResolutionException('Every job middleware must implement JobMiddlewareInterface.');
            }
            $validated[] = $item;
        }
        $this->middleware = $validated;
    }

    /** @param Closure(): void $handler */
    public function run(JobContext $context, Closure $handler): void
    {
        if ($context->tenant() !== null && !$this->hasTenantExecution()) {
            throw new TenantContextUnavailableException('Tenant messages require a configured tenant validation middleware.');
        }
        $next = $handler;
        foreach (array_reverse($this->middleware) as $middleware) {
            $downstream = $next;
            $next = static function () use ($middleware, $context, $downstream): void {
                $middleware->process($context, $downstream);
            };
        }
        $next();
    }

    private function hasTenantExecution(): bool
    {
        foreach ($this->middleware as $middleware) {
            if ($middleware instanceof TenantExecutionMiddlewareInterface) {
                return true;
            }
        }

        return false;
    }
}
