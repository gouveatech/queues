<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Integration\Events;

use GouveaTech\Queues\Contract\QueueEnqueueObserverInterface;
use GouveaTech\Queues\EnqueueResult;
use GouveaTech\Queues\Event\MessageEnqueued;
use GouveaTech\Queues\Message;
use Psr\EventDispatcher\EventDispatcherInterface;

/** Optional PSR-14 bridge. Events contain routing metadata but no message payload. */
final class EventsQueueObserver implements QueueEnqueueObserverInterface
{
    public function __construct(private readonly EventDispatcherInterface $events)
    {
    }

    public function enqueued(Message $message, EnqueueResult $result): void
    {
        $this->events->dispatch(new MessageEnqueued($message, $result));
    }
}
