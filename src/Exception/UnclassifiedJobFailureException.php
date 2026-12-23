<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Exception;

/** Safe marker used when a Throwable has no database-safe class identifier. */
final class UnclassifiedJobFailureException extends QueueException
{
}
