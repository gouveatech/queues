<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use GouveaTech\Queues\Contract\ClockInterface;
use GouveaTech\Queues\Contract\QueueDriverInterface;
use GouveaTech\Queues\Contract\QueueInterface;
use GouveaTech\Queues\Contract\QueueEnqueueObserverInterface;

final class Dispatcher implements QueueInterface
{
    public function __construct(
        private readonly QueueDriverInterface $driver,
        private readonly QueueProcessor $processor,
        private readonly ClockInterface $clock,
        private readonly ?QueueEnqueueObserverInterface $observer = null,
    ) {
    }

    public function dispatch(Message $message): DispatchReceipt
    {
        $envelope = Envelope::initial($message, $this->clock->now());
        $enqueued = $this->driver->enqueue($envelope);
        $this->observer?->enqueued($message, $enqueued);
        $inlineResult = null;
        if (!$enqueued->duplicate && $this->driver->mode() === DriverMode::INLINE
            && $envelope->availableAt <= $this->clock->now()) {
            $inlineResult = $this->processor->processNext($message->queue, $enqueued->messageId);
        }

        return new DispatchReceipt($enqueued->messageId, $enqueued->duplicate, $inlineResult);
    }

    public function processNext(string $queue = 'default'): ?ProcessingResult
    {
        return $this->processor->processNext($queue);
    }

    public function recoverExpired(): int
    {
        return $this->processor->recoverExpired();
    }

    public function failed(): \GouveaTech\Queues\Contract\FailedQueueInterface
    {
        return $this->driver;
    }
}
