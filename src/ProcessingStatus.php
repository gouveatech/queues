<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

enum ProcessingStatus: string
{
    case COMPLETED = 'completed';
    case RETRY_SCHEDULED = 'retry_scheduled';
    case DEAD_LETTERED = 'dead_lettered';
}
