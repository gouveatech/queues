<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Exception;

final class HandlerResolutionException extends QueueException implements NonRetryableJobExceptionInterface
{
}
