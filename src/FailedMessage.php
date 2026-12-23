<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

final class FailedMessage
{
    public function __construct(public readonly Envelope $envelope, public readonly FailureRecord $failure)
    {
    }
}
