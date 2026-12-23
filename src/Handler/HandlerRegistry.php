<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Handler;

use GouveaTech\Queues\Exception\HandlerResolutionException;

/** Explicit mapping from a safe payload handler name to a reviewed container service ID. */
final class HandlerRegistry
{
    /** @var array<string, string> */
    private readonly array $services;

    /** @param array<array-key, mixed> $handlers */
    public function __construct(array $handlers)
    {
        $services = [];
        foreach ($handlers as $name => $serviceId) {
            if (!is_string($name) || preg_match('/\A[a-z][a-z0-9_.:-]{0,127}\z/D', $name) !== 1
                || !is_string($serviceId) || $serviceId === '' || trim($serviceId) !== $serviceId) {
                throw new HandlerResolutionException('Handler registry entries must use valid names and service IDs.');
            }
            if (isset($services[$name])) {
                throw new HandlerResolutionException('Handler registry names must be unique.');
            }
            $services[$name] = $serviceId;
        }
        $this->services = $services;
    }

    public function serviceId(string $handler): string
    {
        return $this->services[$handler] ?? throw new HandlerResolutionException('Message handler is not registered.');
    }
}
