<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Handler;

use Psr\Container\ContainerInterface;
use Psr\Container\NotFoundExceptionInterface;
use Throwable;
use GouveaTech\Queues\Contract\HandlerResolverInterface;
use GouveaTech\Queues\Contract\JobHandlerInterface;
use GouveaTech\Queues\Exception\HandlerResolutionException;

final class ContainerHandlerResolver implements HandlerResolverInterface
{
    public function __construct(private readonly ContainerInterface $container, private readonly HandlerRegistry $registry)
    {
    }

    public function resolve(string $handler): JobHandlerInterface
    {
        $serviceId = $this->registry->serviceId($handler);
        try {
            $service = $this->container->get($serviceId);
        } catch (NotFoundExceptionInterface $failure) {
            throw new HandlerResolutionException('Registered job handler service was not found.', 0, $failure);
        } catch (Throwable $failure) {
            throw new HandlerResolutionException('Registered job handler service could not be resolved.', 0, $failure);
        }
        if (!$service instanceof JobHandlerInterface) {
            throw new HandlerResolutionException('Registered service does not implement JobHandlerInterface.');
        }

        return $service;
    }
}
