<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

interface HandlerResolverInterface
{
    public function resolve(string $handler): JobHandlerInterface;
}
