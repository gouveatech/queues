<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Event;

use GouveaTech\Queues\EnqueueResult;
use GouveaTech\Queues\Message;

/** Payload-free notification that a message was accepted by a queue driver. */
final class MessageEnqueued
{
    public readonly string $messageId;
    public readonly string $queue;
    public readonly bool $duplicate;

    public function __construct(Message $message, EnqueueResult $result)
    {
        $this->messageId = $result->messageId;
        $this->queue = $message->queue;
        $this->duplicate = $result->duplicate;
    }
}
