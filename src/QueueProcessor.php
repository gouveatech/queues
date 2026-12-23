<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateInterval;
use DateTimeImmutable;
use Throwable;
use GouveaTech\Queues\Contract\ClockInterface;
use GouveaTech\Queues\Contract\HandlerResolverInterface;
use GouveaTech\Queues\Contract\QueueDriverInterface;
use GouveaTech\Queues\Contract\RetryPolicyInterface;
use GouveaTech\Queues\Exception\InvalidMessageException;
use GouveaTech\Queues\Exception\UnclassifiedJobFailureException;
use GouveaTech\Queues\Middleware\JobMiddlewarePipeline;

/** Processes one delivery; long-running worker loops belong to the separate Workers component. */
final class QueueProcessor
{
    public function __construct(
        private readonly QueueDriverInterface $driver,
        private readonly HandlerResolverInterface $handlers,
        private readonly RetryPolicyInterface $retryPolicy,
        private readonly JobMiddlewarePipeline $middleware,
        private readonly ClockInterface $clock,
        private readonly int $leaseSeconds = 60,
    ) {
        if ($leaseSeconds < 1 || $leaseSeconds > 86_400) {
            throw new InvalidMessageException('Lease duration must be between 1 second and 24 hours.');
        }
    }

    public function processNext(string $queue = 'default', ?string $messageId = null): ?ProcessingResult
    {
        if (preg_match('/\A[A-Za-z0-9][A-Za-z0-9._-]{0,62}\z/D', $queue) !== 1) {
            throw new InvalidMessageException('Queue name is invalid.');
        }
        $now = $this->clock->now();
        $this->driver->recoverExpired($now, $this->retryPolicy->maxAttempts());
        $leaseUntil = $now->add(new DateInterval('PT' . $this->leaseSeconds . 'S'));
        $lease = $this->driver->reserve($queue, bin2hex(random_bytes(24)), $now, $leaseUntil, $messageId);
        if ($lease === null) {
            return null;
        }

        $renewer = function (int $seconds) use (&$lease): DateTimeImmutable {
            if ($seconds < 1 || $seconds > 86_400) {
                throw new InvalidMessageException('Lease duration must be between 1 second and 24 hours.');
            }
            $renewedAt = $this->clock->now();
            $lease = $this->driver->renew($lease, $renewedAt->add(new DateInterval('PT' . $seconds . 'S')), $renewedAt);

            return $lease->expiresAt;
        };
        $context = new JobContext($lease->envelope, $renewer);
        try {
            $this->middleware->run($context, function () use ($context, $lease): void {
                $handler = $this->handlers->resolve($lease->envelope->message->handler);
                $handler->handle($context, $lease->envelope->message->payload);
            });
        } catch (Throwable $failure) {
            return $this->recordFailure($lease, $failure);
        }

        $this->driver->acknowledge($lease, $this->clock->now());

        return new ProcessingResult($lease->envelope->message->id, ProcessingStatus::COMPLETED, $lease->envelope->attempt);
    }

    public function recoverExpired(): int
    {
        return $this->driver->recoverExpired($this->clock->now(), $this->retryPolicy->maxAttempts());
    }

    private function recordFailure(Lease $lease, Throwable $failure): ProcessingResult
    {
        $failedAt = $this->clock->now();
        $failureType = get_class($failure);
        if (preg_match('/\A[A-Za-z_][A-Za-z0-9_\\\\]{0,190}\z/D', $failureType) !== 1) {
            $failureType = UnclassifiedJobFailureException::class;
        }
        $failureRecord = new FailureRecord($lease->envelope->attempt, $failedAt, $failureType);
        $retryAt = $this->retryPolicy->retryAt($lease->envelope, $failure, $failedAt);
        if ($retryAt !== null) {
            $this->driver->release($lease, $retryAt, $failureRecord, $failedAt);

            return new ProcessingResult(
                $lease->envelope->message->id,
                ProcessingStatus::RETRY_SCHEDULED,
                $lease->envelope->attempt,
                $retryAt,
                $failureRecord->type,
            );
        }
        $this->driver->fail($lease, $failureRecord, $failedAt);

        return new ProcessingResult(
            $lease->envelope->message->id,
            ProcessingStatus::DEAD_LETTERED,
            $lease->envelope->attempt,
            null,
            $failureRecord->type,
        );
    }
}
