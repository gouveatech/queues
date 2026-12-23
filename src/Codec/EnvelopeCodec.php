<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Codec;

use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Validation\JsonData;

/**
 * JSON codec of stored envelopes. The envelope wraps the payload two levels deep (envelope, message), and its
 * node count is the payload's plus the metadata's, so it is decoded with that headroom: any message the
 * constructor accepts round-trips. Payload and metadata are validated again, with their own limits, by Message.
 */
final class EnvelopeCodec
{
    public const MAX_BYTES = JsonData::MAX_PAYLOAD_BYTES + JsonData::MAX_METADATA_BYTES + 4_096;

    /** Envelope and message objects around the payload and metadata. */
    private const WRAPPER_DEPTH = 2;

    public function encode(Envelope $envelope): string
    {
        return JsonData::encode($envelope->toArray(), self::MAX_BYTES, 'Queue envelope');
    }

    public function decode(string $json): Envelope
    {
        return Envelope::fromArray(JsonData::decodeDocument($json, self::MAX_BYTES, self::WRAPPER_DEPTH, 'Queue envelope'));
    }
}
