<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Codec;

use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Validation\JsonData;

final class EnvelopeCodec
{
    public function encode(Envelope $envelope): string
    {
        return JsonData::encode($envelope->toArray(), JsonData::MAX_PAYLOAD_BYTES + JsonData::MAX_METADATA_BYTES + 4_096, 'Queue envelope');
    }

    public function decode(string $json): Envelope
    {
        return Envelope::fromArray(JsonData::decode($json, JsonData::MAX_PAYLOAD_BYTES + JsonData::MAX_METADATA_BYTES + 4_096, 'Queue envelope'));
    }
}
