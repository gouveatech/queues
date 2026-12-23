<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Unit;

use GouveaTech\Queues\EnqueueResult;
use GouveaTech\Queues\Event\MessageEnqueued;
use GouveaTech\Queues\Integration\Events\EventsQueueObserver;
use GouveaTech\Queues\Message;
use PHPUnit\Framework\TestCase;
use Psr\EventDispatcher\EventDispatcherInterface;

final class EventsQueueObserverTest extends TestCase
{
    public function testEventDoesNotExposeMessagePayload(): void
    {
        $recorded = new RecordedQueueEvents();
        $dispatcher = new class($recorded) implements EventDispatcherInterface {
            public function __construct(private readonly RecordedQueueEvents $recorded)
            {
            }

            public function dispatch(object $event): object
            {
                $this->recorded->items[] = $event;
                return $event;
            }
        };
        $observer = new EventsQueueObserver($dispatcher);
        $message = new Message('mail.send', ['secret' => 'sensitive-content'], 'emails');
        $observer->enqueued($message, new EnqueueResult($message->id, false));

        self::assertCount(1, $recorded->items);
        $event = $recorded->items[0];
        self::assertInstanceOf(MessageEnqueued::class, $event);
        self::assertSame($message->id, $event->messageId);
        self::assertFalse(property_exists($event, 'payload'));
    }
}

final class RecordedQueueEvents
{
    /** @var list<object> */
    public array $items = [];
}
