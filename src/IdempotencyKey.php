<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

/** Stable hashed scope for a message idempotency key; typed tenant IDs remain distinct. */
final class IdempotencyKey
{
    public static function fingerprint(Message $message): ?string
    {
        if ($message->idempotencyKey === null) {
            return null;
        }
        $tenant = $message->tenant;
        $tenantType = $tenant === null ? 'none' : $tenant->type;
        $tenantValue = $tenant === null ? '' : $tenant->value;

        return hash('sha256', $tenantType . "\0" . $tenantValue . "\0" . $message->idempotencyKey);
    }
}
