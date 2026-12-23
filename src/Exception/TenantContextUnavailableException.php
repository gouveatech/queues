<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Exception;

final class TenantContextUnavailableException extends QueueException implements NonRetryableJobExceptionInterface
{
}
