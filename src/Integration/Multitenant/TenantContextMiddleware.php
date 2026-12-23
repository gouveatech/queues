<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Integration\Multitenant;

use Closure;
use GouveaTech\Multitenant\TenantContext;
use GouveaTech\Multitenant\TenantRegistryInterface;
use GouveaTech\Multitenant\TenantScope;
use GouveaTech\Queues\Contract\TenantExecutionMiddlewareInterface;
use GouveaTech\Queues\JobContext;

/** Resolves the tenant against the current registry before activating its Fiber-local scope. */
final class TenantContextMiddleware implements TenantExecutionMiddlewareInterface
{
    public function __construct(private readonly TenantScope $scope, private readonly TenantRegistryInterface $registry)
    {
    }

    public function process(JobContext $context, Closure $next): void
    {
        $identity = $context->tenant();
        if ($identity === null) {
            if ($this->scope->current() !== null) {
                throw new \GouveaTech\Queues\Exception\TenantContextUnavailableException(
                    'A tenant-free job cannot run inside an active tenant scope.',
                );
            }
            $next();

            return;
        }
        $tenant = TenantContext::fromArray([
            'version' => 1,
            'tenant_id' => $identity->toArray(),
        ], $this->registry);
        $this->scope->run($tenant, static function () use ($next): void {
            $next();
        });
    }
}
