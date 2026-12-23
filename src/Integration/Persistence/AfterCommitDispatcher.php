<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Integration\Persistence;

use GouveaTech\Persistence\Transaction\TransactionManager;
use GouveaTech\Queues\Contract\QueueInterface;
use GouveaTech\Queues\Message;

/** Dispatches after the outermost managed commit; it does not provide an outbox guarantee. */
final class AfterCommitDispatcher
{
    public function __construct(private readonly QueueInterface $queue, private readonly TransactionManager $transactions)
    {
    }

    /** Dispatch failures propagate from afterCommit as Persistence AfterCommitException after commit succeeds. */
    public function dispatch(Message $message): void
    {
        $this->transactions->afterCommit(function () use ($message): void {
            $this->queue->dispatch($message);
        });
    }
}
