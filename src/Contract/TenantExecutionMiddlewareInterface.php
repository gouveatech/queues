<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

/** Marks a middleware that validates and activates tenant identities before the handler runs. */
interface TenantExecutionMiddlewareInterface extends JobMiddlewareInterface
{
}
