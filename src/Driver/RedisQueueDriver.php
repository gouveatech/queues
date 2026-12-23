<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Driver;

use DateTimeImmutable;
use Closure;
use GouveaTech\Queues\Codec\EnvelopeCodec;
use GouveaTech\Queues\Contract\QueueDriverInterface;
use GouveaTech\Queues\DriverMode;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\EnqueueResult;
use GouveaTech\Queues\Exception\InvalidMessageException;
use GouveaTech\Queues\Exception\LeaseExpiredException;
use GouveaTech\Queues\Exception\LeaseOwnershipException;
use GouveaTech\Queues\Exception\QueueDriverException;
use GouveaTech\Queues\FailedMessage;
use GouveaTech\Queues\FailureRecord;
use GouveaTech\Queues\Lease;
use GouveaTech\Queues\IdempotencyKey;
use GouveaTech\Queues\QueueNames;
use GouveaTech\Queues\Timestamp;
use Throwable;

/**
 * Redis driver. Every state transition is one Lua script; keys for each queue share a cluster hash tag.
 * The payload hash holds the envelope as enqueued and is never rewritten; attempt, priority and availability
 * live in the meta hash, so Lua never decodes or re-encodes JSON. Undecodable entries are quarantined in the
 * `invalid` sorted set instead of blocking the queue.
 */
final class RedisQueueDriver implements QueueDriverInterface
{
    /** Reads "attempt|priority|available_at_ms" from the meta hash; nil for a missing or malformed entry. */
    private const META_LUA = <<<'LUA'
local function meta(key, id)
  local value = redis.call('HGET', key, id)
  if not value then return nil end
  local attempt, priority, available = string.match(value, '^(%d+)|(%d)|(%d+)$')
  if not attempt or string.len(attempt) > 7 or string.len(available) > 15 then return nil end
  return tonumber(attempt), priority, available
end

LUA;

    private readonly EnvelopeCodec $codec;
    private readonly Closure $redisEval;

    /** @var array<string, true> */
    private array $knownQueues = [];

    /** @param list<string> $queues persisted queues to scan for expired leases on startup */
    public function __construct(
        private readonly object $redis,
        private readonly string $namespace = 'default',
        array $queues = ['default'],
        ?EnvelopeCodec $codec = null,
    ) {
        if ((!is_a($redis, 'Redis') && !is_a($redis, 'RedisCluster'))
            || preg_match('/\A[A-Za-z0-9][A-Za-z0-9._-]{0,62}\z/D', $namespace) !== 1) {
            throw new QueueDriverException('Redis queue driver requires ext-redis and a safe namespace.');
        }
        $this->redisEval = Closure::fromCallable([$redis, 'eval']);
        $this->codec = $codec ?? new EnvelopeCodec();
        foreach ($queues as $queue) {
            $this->registerQueue($queue);
        }
    }

    public function registerQueue(string $queue): void
    {
        QueueNames::assertValid($queue);
        $this->knownQueues[$queue] = true;
    }

    public function mode(): DriverMode
    {
        return DriverMode::PERSISTENT;
    }

    public function enqueue(Envelope $envelope): EnqueueResult
    {
        $message = $envelope->message;
        $this->registerQueue($message->queue);
        $this->persistQueueName($message->queue);
        $keys = $this->keys($message->queue);
        $idem = IdempotencyKey::fingerprint($message) ?? '';
        $script = <<<'LUA'
if ARGV[5] ~= '' then
  local existing = redis.call('HGET', KEYS[2], ARGV[5])
  if existing then return {existing, 1} end
end
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then return {'', -1} end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[4], ARGV[1], ARGV[6] .. '|' .. ARGV[3] .. '|' .. ARGV[4])
if ARGV[5] ~= '' then redis.call('HSET', KEYS[2], ARGV[5], ARGV[1]) end
redis.call('ZADD', KEYS[3], ARGV[4], ARGV[1])
return {ARGV[1], 0}
LUA;
        $result = $this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['ready'][$message->priority], $keys['meta'],
            $message->id, $this->codec->encode($envelope), (string) $message->priority,
            (string) Timestamp::toMilliseconds($envelope->availableAt), $idem, (string) $envelope->attempt], 4);
        if (!is_array($result) || !isset($result[0], $result[1]) || !is_string($result[0])) {
            throw new QueueDriverException('Redis queue enqueue returned an invalid result.');
        }
        $status = $this->integerResult($result[1]);
        if ($status < 0) {
            throw new QueueDriverException('A message with this ID already exists in the Redis queue.');
        }
        return new EnqueueResult($result[0], $status === 1);
    }

    public function reserve(string $queue, string $ownerToken, DateTimeImmutable $now, DateTimeImmutable $leaseUntil, ?string $messageId = null): ?Lease
    {
        $this->registerQueue($queue);
        $nowMs = Timestamp::toMilliseconds($now);
        $untilMs = Timestamp::toMilliseconds($leaseUntil);
        if ($untilMs <= $nowMs || preg_match('/\A[a-f0-9]{48}\z/D', $ownerToken) !== 1) {
            throw new QueueDriverException('Lease reservation parameters are invalid.');
        }
        $keys = $this->keys($queue);
        // Lua never decodes the payload: the attempt lives in the meta hash, so numbers in the payload are never
        // re-encoded by cjson (which keeps 14 significant digits). An ID without payload or with broken meta is
        // moved out of the ready set instead of blocking the queue.
        $script = self::META_LUA . <<<'LUA'
for _ = 1, 64 do
  local found = ''
  local foundPriority = -1
  if ARGV[3] ~= '' then
    for priority = 9, 0, -1 do
      local score = redis.call('ZSCORE', KEYS[priority + 9], ARGV[3])
      if score and tonumber(score) <= tonumber(ARGV[1]) then found = ARGV[3]; foundPriority = priority; break end
    end
  else
    for priority = 9, 0, -1 do
      local ids = redis.call('ZRANGEBYSCORE', KEYS[priority + 9], '-inf', ARGV[1], 'LIMIT', 0, 1)
      if #ids > 0 then found = ids[1]; foundPriority = priority; break end
    end
  end
  if found == '' then return {} end
  redis.call('ZREM', KEYS[foundPriority + 9], found)
  local payload = redis.call('HGET', KEYS[1], found)
  local attempt, priority, available = meta(KEYS[7], found)
  if not payload then
    redis.call('HDEL', KEYS[7], found)
  elseif not attempt then
    redis.call('ZADD', KEYS[8], ARGV[1], found)
  else
    attempt = attempt + 1
    redis.call('HSET', KEYS[7], found, string.format('%d', attempt) .. '|' .. priority .. '|' .. available)
    redis.call('HSET', KEYS[4], found, ARGV[2])
    redis.call('ZADD', KEYS[3], ARGV[4], found)
    return {found, payload, string.format('%d', attempt), available}
  end
  if ARGV[3] ~= '' then return {} end
end
return {}
LUA;
        for ($quarantined = 0; $quarantined < 64; $quarantined++) {
            $result = $this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'], $keys['failures'],
                $keys['dead'], $keys['meta'], $keys['invalid'], ...$keys['ready'],
                (string) $nowMs, $ownerToken, $messageId ?? '', (string) $untilMs], 18);
            if (!is_array($result)) {
                throw new QueueDriverException('Redis queue reservation returned an invalid result.');
            }
            if ($result === []) {
                return null;
            }
            if (!isset($result[0], $result[1], $result[2], $result[3]) || !is_string($result[0]) || !is_string($result[1])) {
                throw new QueueDriverException('Redis queue reservation returned malformed data.');
            }
            try {
                $envelope = $this->storedEnvelope($result[0], $queue, $result[1], $this->integerResult($result[2]), $this->integerResult($result[3]));
            } catch (InvalidMessageException) {
                $this->quarantine($keys, $result[0], $ownerToken, $nowMs, $this->integerResult($result[2]));
                if ($messageId !== null) {
                    return null;
                }
                continue;
            }
            return new Lease($envelope, $ownerToken, $leaseUntil);
        }

        return null;
    }

    public function acknowledge(Lease $lease, DateTimeImmutable $now): void
    {
        $keys = $this->keys($lease->envelope->message->queue);
        $message = $lease->envelope->message;
        $idem = IdempotencyKey::fingerprint($message) ?? '';
        $script = <<<'LUA'
local id = ARGV[1]
if redis.call('HGET', KEYS[4], id) ~= ARGV[2] then return 0 end
local expires = redis.call('ZSCORE', KEYS[3], id)
if not expires or tonumber(expires) <= tonumber(ARGV[3]) then return 0 end
redis.call('HDEL', KEYS[1], id); redis.call('HDEL', KEYS[4], id); redis.call('HDEL', KEYS[5], id); redis.call('ZREM', KEYS[3], id)
redis.call('HDEL', KEYS[6], id)
if ARGV[4] ~= '' and redis.call('HGET', KEYS[2], ARGV[4]) == id then redis.call('HDEL', KEYS[2], ARGV[4]) end
return 1
LUA;
        $result = $this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'], $keys['failures'],
            $keys['meta'], $message->id, $lease->tokenForDriver(), (string) Timestamp::toMilliseconds($now), $idem], 6);
        if ($this->integerResult($result) !== 1) {
            throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
        }
    }

    public function renew(Lease $lease, DateTimeImmutable $leaseUntil, DateTimeImmutable $now): Lease
    {
        $nowMs = Timestamp::toMilliseconds($now);
        $untilMs = Timestamp::toMilliseconds($leaseUntil);
        if ($untilMs <= $nowMs) {
            throw new QueueDriverException('A renewed lease must end after the current time.');
        }
        $keys = $this->keys($lease->envelope->message->queue);
        $script = <<<'LUA'
local id = ARGV[1]
if redis.call('HGET', KEYS[2], id) ~= ARGV[2] then return 0 end
local expires = redis.call('ZSCORE', KEYS[1], id)
if not expires or tonumber(expires) <= tonumber(ARGV[3]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[4], id)
return 1
LUA;
        $result = $this->eval($script, [$keys['leases'], $keys['tokens'], $lease->envelope->message->id, $lease->tokenForDriver(),
            (string) $nowMs, (string) $untilMs], 2);
        if ($this->integerResult($result) !== 1) {
            throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
        }

        return new Lease($lease->envelope, $lease->tokenForDriver(), $leaseUntil);
    }

    public function release(Lease $lease, DateTimeImmutable $availableAt, FailureRecord $failure, DateTimeImmutable $now): void
    {
        $keys = $this->keys($lease->envelope->message->queue);
        $script = self::META_LUA . <<<'LUA'
local id = ARGV[1]
if redis.call('HGET', KEYS[4], id) ~= ARGV[2] then return 0 end
local expires = redis.call('ZSCORE', KEYS[3], id)
if not expires or tonumber(expires) <= tonumber(ARGV[3]) then return 0 end
local attempt, priority = meta(KEYS[7], id)
if not attempt then return -1 end
redis.call('HSET', KEYS[7], id, string.format('%d', attempt) .. '|' .. priority .. '|' .. ARGV[4])
redis.call('HSET', KEYS[5], id, ARGV[5])
redis.call('ZREM', KEYS[3], id); redis.call('HDEL', KEYS[4], id)
redis.call('ZADD', KEYS[9 + tonumber(priority)], ARGV[4], id)
return 1
LUA;
        $result = $this->integerResult($this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'],
            $keys['failures'], $keys['dead'], $keys['meta'], $keys['invalid'], ...$keys['ready'],
            $lease->envelope->message->id, $lease->tokenForDriver(), (string) Timestamp::toMilliseconds($now),
            (string) Timestamp::toMilliseconds($availableAt), $this->encodeFailure($failure)], 18));
        if ($result === -1) {
            throw new QueueDriverException('Redis queue contains invalid stored metadata.');
        }
        if ($result !== 1) {
            throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
        }
    }

    public function fail(Lease $lease, FailureRecord $failure, DateTimeImmutable $now): void
    {
        $keys = $this->keys($lease->envelope->message->queue);
        $script = <<<'LUA'
local id = ARGV[1]
if redis.call('HGET', KEYS[4], id) ~= ARGV[2] then return 0 end
local expires = redis.call('ZSCORE', KEYS[3], id)
if not expires or tonumber(expires) <= tonumber(ARGV[3]) then return 0 end
redis.call('HSET', KEYS[5], id, ARGV[4]); redis.call('ZREM', KEYS[3], id)
redis.call('ZADD', KEYS[6], ARGV[5], id); redis.call('HDEL', KEYS[4], id)
return 1
LUA;
        $result = $this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'], $keys['failures'],
            $keys['dead'], $lease->envelope->message->id, $lease->tokenForDriver(), (string) Timestamp::toMilliseconds($now),
            $this->encodeFailure($failure), (string) Timestamp::toMilliseconds($failure->failedAt)], 6);
        if ($this->integerResult($result) !== 1) {
            throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
        }
    }

    /** Recovers every queue this namespace ever stored a message in, plus the ones registered in this process. */
    public function recoverExpired(DateTimeImmutable $now, int $maxAttempts): int
    {
        if ($maxAttempts < 1 || $maxAttempts > 100) {
            throw new QueueDriverException('Maximum attempts must be between 1 and 100.');
        }
        foreach ($this->persistedQueueNames() as $queue) {
            $this->registerQueue($queue);
        }
        $total = 0;
        foreach (array_keys($this->knownQueues) as $queue) {
            $total += $this->recoverQueue($queue, $now, $maxAttempts);
        }
        return $total;
    }

    public function recoverQueue(string $queue, DateTimeImmutable $now, int $maxAttempts): int
    {
        $this->registerQueue($queue);
        if ($maxAttempts < 1 || $maxAttempts > 100) {
            throw new QueueDriverException('Maximum attempts must be between 1 and 100.');
        }
        $keys = $this->keys($queue);
        $script = self::META_LUA . <<<'LUA'
local ids = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', ARGV[1], 'LIMIT', 0, 1000)
local count = 0
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[3], id); redis.call('HDEL', KEYS[4], id)
  local attempt, priority = meta(KEYS[7], id)
  if redis.call('HEXISTS', KEYS[1], id) == 0 then
    redis.call('HDEL', KEYS[7], id)
  elseif not attempt then
    redis.call('ZADD', KEYS[8], ARGV[1], id)
  else
    local failure = '{"attempt":' .. string.format('%d', attempt) .. ',"failed_at_ms":' .. ARGV[1] .. ',"type":' .. ARGV[3] .. '}'
    redis.call('HSET', KEYS[5], id, failure)
    if attempt >= tonumber(ARGV[2]) then
      redis.call('ZADD', KEYS[6], ARGV[1], id)
    else
      redis.call('HSET', KEYS[7], id, string.format('%d', attempt) .. '|' .. priority .. '|' .. ARGV[1])
      redis.call('ZADD', KEYS[9 + tonumber(priority)], ARGV[1], id)
    end
    count = count + 1
  end
end
return count
LUA;
        return $this->integerResult($this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'],
            $keys['failures'], $keys['dead'], $keys['meta'], $keys['invalid'], ...$keys['ready'],
            (string) Timestamp::toMilliseconds($now), (string) $maxAttempts, json_encode(LeaseExpiredException::class, JSON_THROW_ON_ERROR)], 18));
    }

    public function listFailed(string $queue = 'default', int $limit = 100): array
    {
        $this->registerQueue($queue);
        if ($limit < 1 || $limit > 1_000) {
            throw new QueueDriverException('Failed message limit must be between 1 and 1000.');
        }
        $keys = $this->keys($queue);
        $script = self::META_LUA . <<<'LUA'
local ids = redis.call('ZREVRANGE', KEYS[2], 0, tonumber(ARGV[1]) - 1)
local result = {}
for _, id in ipairs(ids) do
  local payload = redis.call('HGET', KEYS[1], id)
  local failure = redis.call('HGET', KEYS[3], id)
  local attempt, _, available = meta(KEYS[4], id)
  if not payload or not failure or not attempt then return {'invalid'} end
  table.insert(result, id); table.insert(result, payload); table.insert(result, failure)
  table.insert(result, string.format('%d', attempt)); table.insert(result, available)
end
return result
LUA;
        $rows = $this->eval($script, [$keys['messages'], $keys['dead'], $keys['failures'], $keys['meta'], (string) $limit], 4);
        if (!is_array($rows) || count($rows) % 5 !== 0) {
            throw new QueueDriverException('Redis failed queue contains invalid stored metadata.');
        }
        $rows = array_values($rows);
        $items = [];
        for ($index = 0; $index < count($rows); $index += 5) {
            try {
                if (!is_string($rows[$index]) || !is_string($rows[$index + 1]) || !is_string($rows[$index + 2])) {
                    throw new InvalidMessageException('Malformed failed queue record.');
                }
                $envelope = $this->storedEnvelope($rows[$index], $queue, $rows[$index + 1], $this->integerResult($rows[$index + 3]),
                    $this->integerResult($rows[$index + 4]));
                $failureData = json_decode($rows[$index + 2], true, 8, JSON_THROW_ON_ERROR);
                if (!is_array($failureData) || !isset($failureData['attempt'], $failureData['failed_at_ms'], $failureData['type'])) {
                    throw new InvalidMessageException('Malformed failed queue metadata.');
                }
                $items[] = new FailedMessage($envelope, new FailureRecord($this->failureInteger($failureData, 'attempt'),
                    Timestamp::fromMilliseconds($this->failureInteger($failureData, 'failed_at_ms')),
                    $this->failureString($failureData, 'type')));
            } catch (\JsonException|InvalidMessageException) {
                throw new QueueDriverException('Redis failed queue contains invalid stored metadata.');
            }
        }
        return $items;
    }

    public function retryFailed(string $messageId, DateTimeImmutable $availableAt, string $queue = 'default'): bool
    {
        $this->registerQueue($queue);
        $keys = $this->keys($queue);
        $script = self::META_LUA . <<<'LUA'
local id = ARGV[1]
if not redis.call('ZSCORE', KEYS[3], id) then return 0 end
if redis.call('HEXISTS', KEYS[1], id) == 0 then return 0 end
local attempt, priority = meta(KEYS[4], id)
if not attempt then return 0 end
redis.call('HSET', KEYS[4], id, '0|' .. priority .. '|' .. ARGV[2]); redis.call('HDEL', KEYS[2], id)
redis.call('ZREM', KEYS[3], id); redis.call('ZADD', KEYS[5 + tonumber(priority)], ARGV[2], id)
return 1
LUA;
        return $this->integerResult($this->eval($script, [$keys['messages'], $keys['failures'], $keys['dead'], $keys['meta'], ...$keys['ready'],
            $messageId, (string) Timestamp::toMilliseconds($availableAt)], 14)) === 1;
    }

    /**
     * The envelope of a stored message: the immutable enqueued payload with the authoritative attempt and
     * availability. A payload that belongs to another message or queue is rejected as tampered.
     */
    private function storedEnvelope(string $id, string $queue, string $payload, int $attempt, int $availableAtMs): Envelope
    {
        $envelope = $this->codec->decode($payload);
        if ($envelope->message->id !== $id || $envelope->message->queue !== $queue) {
            throw new InvalidMessageException('Stored payload does not belong to its entry.');
        }

        return $envelope->rescheduled(Timestamp::fromMilliseconds($availableAtMs), $attempt);
    }

    /** @param array{leases: string, tokens: string, failures: string, invalid: string} $keys */
    private function quarantine(array $keys, string $id, string $ownerToken, int $nowMs, int $attempt): void
    {
        $script = <<<'LUA'
local id = ARGV[1]
if redis.call('HGET', KEYS[2], id) ~= ARGV[2] then return 0 end
redis.call('ZREM', KEYS[1], id); redis.call('HDEL', KEYS[2], id)
redis.call('HSET', KEYS[3], id, ARGV[3]); redis.call('ZADD', KEYS[4], ARGV[4], id)
return 1
LUA;
        $failure = json_encode(['attempt' => $attempt, 'failed_at_ms' => $nowMs, 'type' => InvalidMessageException::class], JSON_THROW_ON_ERROR);
        $this->eval($script, [$keys['leases'], $keys['tokens'], $keys['failures'], $keys['invalid'], $id, $ownerToken, $failure, (string) $nowMs], 4);
    }

    private function persistQueueName(string $queue): void
    {
        $this->eval("redis.call('SADD', KEYS[1], ARGV[1]) return 1", [$this->registryKey(), $queue], 1);
    }

    /** @return list<string> */
    private function persistedQueueNames(): array
    {
        $names = $this->eval("return redis.call('SMEMBERS', KEYS[1])", [$this->registryKey()], 1);
        if (!is_array($names)) {
            throw new QueueDriverException('Redis queue registry returned an invalid result.');
        }
        $valid = [];
        foreach ($names as $name) {
            if (is_string($name) && preg_match('/\A[A-Za-z0-9][A-Za-z0-9._-]{0,62}\z/D', $name) === 1) {
                $valid[] = $name;
            }
        }

        return $valid;
    }

    private function registryKey(): string
    {
        return 'gouveatech:queues:{' . $this->namespace . '}:queues';
    }

    /** @param list<string> $arguments @return mixed */
    private function eval(string $script, array $arguments, int $keyCount): mixed
    {
        try {
            $result = ($this->redisEval)($script, $arguments, $keyCount);
            if ($result === false) {
                throw new QueueDriverException('Redis rejected an atomic queue operation.');
            }
            return $result;
        } catch (QueueDriverException $failure) {
            throw $failure;
        } catch (Throwable) {
            throw new QueueDriverException('Redis queue operation failed. Check Redis availability and permissions.');
        }
    }

    /**
     * @return array{messages: string, idempotency: string, leases: string, tokens: string, failures: string, dead: string,
     *     meta: string, invalid: string, ready: list<string>}
     */
    private function keys(string $queue): array
    {
        QueueNames::assertValid($queue);
        $root = 'gouveatech:queues:{' . $this->namespace . ':' . $queue . '}:';
        $ready = [];
        for ($priority = 0; $priority <= 9; $priority++) {
            $ready[] = $root . 'ready:' . $priority;
        }
        return ['messages' => $root . 'messages', 'idempotency' => $root . 'idempotency', 'leases' => $root . 'leases',
            'tokens' => $root . 'tokens', 'failures' => $root . 'failures', 'dead' => $root . 'dead', 'meta' => $root . 'meta',
            'invalid' => $root . 'invalid', 'ready' => $ready];
    }

    private function encodeFailure(FailureRecord $failure): string
    {
        return json_encode(['attempt' => $failure->attempt, 'failed_at_ms' => Timestamp::toMilliseconds($failure->failedAt),
            'type' => $failure->type], JSON_THROW_ON_ERROR);
    }

    private function integerResult(mixed $value): int
    {
        if (is_int($value)) {
            return $value;
        }
        if (is_string($value) && preg_match('/\A-?[0-9]+\z/D', $value) === 1) {
            return (int) $value;
        }
        throw new QueueDriverException('Redis queue returned an invalid numeric result.');
    }

    /** @param array<array-key, mixed> $data */
    private function failureInteger(array $data, string $key): int
    {
        return $this->integerResult($data[$key] ?? null);
    }

    /** @param array<array-key, mixed> $data */
    private function failureString(array $data, string $key): string
    {
        $value = $data[$key] ?? null;
        if (!is_string($value)) {
            throw new QueueDriverException('Redis queue returned invalid failure metadata.');
        }
        return $value;
    }
}
