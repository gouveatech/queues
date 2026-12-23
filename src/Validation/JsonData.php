<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Validation;

use GouveaTech\Queues\Exception\InvalidMessageException;
use JsonException;

/** Validates and encodes JSON data without object deserialization. */
final class JsonData
{
    public const MAX_PAYLOAD_BYTES = 65_536;
    public const MAX_METADATA_BYTES = 8_192;
    public const MAX_DEPTH = 16;
    private const MAX_NODES = 4_096;

    /**
     * @param array<array-key, mixed> $data
     * @return array<array-key, mixed>
     */
    public static function validate(array $data, int $maxBytes, string $label): array
    {
        $nodes = 0;
        self::validateValue($data, 0, $nodes, $label);
        self::encode($data, $maxBytes, $label);

        return $data;
    }

    /** @param array<array-key, mixed> $data */
    public static function encode(array $data, int $maxBytes, string $label): string
    {
        try {
            $json = json_encode($data, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_PRESERVE_ZERO_FRACTION);
        } catch (JsonException) {
            throw new InvalidMessageException($label . ' must contain valid UTF-8 JSON values.');
        }
        if (strlen($json) > $maxBytes) {
            throw new InvalidMessageException($label . ' exceeds the configured JSON size limit.');
        }

        return $json;
    }

    /** @return array<array-key, mixed> */
    public static function decode(string $json, int $maxBytes, string $label): array
    {
        if (strlen($json) > $maxBytes) {
            throw new InvalidMessageException($label . ' exceeds the configured JSON size limit.');
        }
        try {
            $decoded = json_decode($json, true, self::MAX_DEPTH, JSON_THROW_ON_ERROR | JSON_BIGINT_AS_STRING);
        } catch (JsonException) {
            throw new InvalidMessageException($label . ' is not valid JSON.');
        }
        if (!is_array($decoded)) {
            throw new InvalidMessageException($label . ' must decode to an object or array.');
        }

        return self::validate($decoded, $maxBytes, $label);
    }

    private static function validateValue(mixed $value, int $depth, int &$nodes, string $label): void
    {
        $nodes++;
        if ($nodes > self::MAX_NODES || $depth > self::MAX_DEPTH) {
            throw new InvalidMessageException($label . ' exceeds the configured JSON structure limits.');
        }
        if ($value === null || is_bool($value) || is_int($value) || is_string($value)) {
            return;
        }
        if (is_float($value)) {
            if (!is_finite($value)) {
                throw new InvalidMessageException($label . ' cannot contain non-finite numbers.');
            }

            return;
        }
        if (!is_array($value)) {
            throw new InvalidMessageException($label . ' accepts only JSON scalars and arrays; objects are forbidden.');
        }
        foreach ($value as $child) {
            self::validateValue($child, $depth + 1, $nodes, $label);
        }
    }
}
