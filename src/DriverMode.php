<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

enum DriverMode: string
{
    case INLINE = 'inline';
    case PERSISTENT = 'persistent';
}
