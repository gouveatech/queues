<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Support;

use Closure;
use PDO;
use PDOException;
use PDOStatement;

/**
 * PDO test double that runs a hook inside the reservation transaction (after the candidate row is locked, before
 * it is marked leased) and can inject transient PDO failures, so interleavings are deterministic, not timed.
 */
final class HookPdo extends PDO
{
    public ?Closure $beforeReserveUpdate = null;

    /** @var list<array{0: string, 1: int}> SQLSTATE and driver code thrown by the next prepare() calls */
    public array $injectedFailures = [];

    public int $reserveUpdates = 0;

    /** @param array<int, mixed> $options */
    public function prepare(string $query, array $options = []): PDOStatement|false
    {
        if ($this->injectedFailures !== []) {
            [$state, $code] = array_shift($this->injectedFailures);
            $failure = new PDOException('injected failure');
            $failure->errorInfo = [$state, $code, 'injected failure'];
            throw $failure;
        }
        if (str_contains($query, 'SET status = :leased')) {
            $this->reserveUpdates++;
            $hook = $this->beforeReserveUpdate;
            if ($hook !== null) {
                $this->beforeReserveUpdate = null;
                $hook();
            }
        }

        return parent::prepare($query, $options);
    }
}
