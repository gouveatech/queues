<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

use GouveaTech\Queues\DispatchReceipt;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\ProcessingResult;

interface QueueInterface
{
    public function dispatch(Message $message): DispatchReceipt;

    public function processNext(string $queue = 'default'): ?ProcessingResult;

    public function recoverExpired(): int;

    public function failed(): FailedQueueInterface;
}
