<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

use GouveaTech\Queues\EnqueueResult;
use GouveaTech\Queues\Message;

interface QueueEnqueueObserverInterface
{
    public function enqueued(Message $message, EnqueueResult $result): void;
}
