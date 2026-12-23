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

/** Redis driver. Every state transition is one Lua script; keys for each queue share a cluster hash tag. */
final class RedisQueueDriver implements QueueDriverInterface
{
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
        $keys = $this->keys($message->queue);
        $idem = IdempotencyKey::fingerprint($message) ?? '';
        $script = <<<'LUA'
if ARGV[5] ~= '' then
  local existing = redis.call('HGET', KEYS[2], ARGV[5])
  if existing then return {existing, 1} end
end
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then return {'', -1} end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
if ARGV[5] ~= '' then redis.call('HSET', KEYS[2], ARGV[5], ARGV[1]) end
redis.call('ZADD', KEYS[3], ARGV[4], ARGV[1])
return {ARGV[1], 0}
LUA;
        $result = $this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['ready'][$message->priority],
            $message->id, $this->codec->encode($envelope), (string) $message->priority,
            (string) Timestamp::toMilliseconds($envelope->availableAt), $idem], 3);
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
        $script = <<<'LUA'
local found = ''
local foundPriority = -1
if ARGV[3] ~= '' then
  for priority = 9, 0, -1 do
    local score = redis.call('ZSCORE', KEYS[priority + 7], ARGV[3])
    if score and tonumber(score) <= tonumber(ARGV[1]) then found = ARGV[3]; foundPriority = priority; break end
  end
else
  for priority = 9, 0, -1 do
    local ids = redis.call('ZRANGEBYSCORE', KEYS[priority + 7], '-inf', ARGV[1], 'LIMIT', 0, 1)
    if #ids > 0 then found = ids[1]; foundPriority = priority; break end
  end
end
if found == '' then return {} end
local payload = redis.call('HGET', KEYS[1], found)
if not payload then return {} end
local envelope = cjson.decode(payload)
envelope.attempt = tonumber(envelope.attempt or 0) + 1
payload = cjson.encode(envelope)
redis.call('ZREM', KEYS[foundPriority + 7], found)
redis.call('HSET', KEYS[1], found, payload)
redis.call('HSET', KEYS[4], found, ARGV[2])
redis.call('ZADD', KEYS[3], ARGV[4], found)
return {found, payload}
LUA;
        $result = $this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'], $keys['failures'],
            $keys['dead'], ...$keys['ready'], (string) $nowMs, $ownerToken, $messageId ?? '', (string) $untilMs], 16);
        if (!is_array($result)) {
            throw new QueueDriverException('Redis queue reservation returned an invalid result.');
        }
        if ($result === []) {
            return null;
        }
        if (!isset($result[0], $result[1]) || !is_string($result[0]) || !is_string($result[1])) {
            throw new QueueDriverException('Redis queue reservation returned malformed data.');
        }
        try {
            $envelope = $this->codec->decode($result[1]);
        } catch (InvalidMessageException) {
            throw new QueueDriverException('Redis queue contains an invalid stored message. Repair or quarantine it before processing.');
        }
        return new Lease($envelope, $ownerToken, $leaseUntil);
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
if ARGV[4] ~= '' then redis.call('HDEL', KEYS[2], ARGV[4]) end
return 1
LUA;
        $result = $this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'], $keys['failures'],
            $message->id, $lease->tokenForDriver(), (string) Timestamp::toMilliseconds($now), $idem], 5);
        if ($this->integerResult($result) !== 1) {
            throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
        }
    }

    public function release(Lease $lease, DateTimeImmutable $availableAt, FailureRecord $failure, DateTimeImmutable $now): void
    {
        $keys = $this->keys($lease->envelope->message->queue);
        $envelope = $lease->envelope->rescheduled($availableAt, $lease->envelope->attempt);
        $script = <<<'LUA'
local id = ARGV[1]
if redis.call('HGET', KEYS[4], id) ~= ARGV[2] then return 0 end
local expires = redis.call('ZSCORE', KEYS[3], id)
if not expires or tonumber(expires) <= tonumber(ARGV[3]) then return 0 end
redis.call('HSET', KEYS[1], id, ARGV[4]); redis.call('HSET', KEYS[5], id, ARGV[7])
redis.call('ZREM', KEYS[3], id); redis.call('HDEL', KEYS[4], id)
redis.call('ZADD', KEYS[7 + tonumber(ARGV[5])], ARGV[6], id)
return 1
LUA;
        $result = $this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'], $keys['failures'],
            $keys['dead'], ...$keys['ready'], $envelope->message->id, $lease->tokenForDriver(), (string) Timestamp::toMilliseconds($now),
            $this->codec->encode($envelope), (string) $envelope->message->priority, (string) Timestamp::toMilliseconds($availableAt),
            $this->encodeFailure($failure)], 16);
        if ($this->integerResult($result) !== 1) {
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

    public function recoverExpired(DateTimeImmutable $now, int $maxAttempts): int
    {
        if ($maxAttempts < 1 || $maxAttempts > 100) {
            throw new QueueDriverException('Maximum attempts must be between 1 and 100.');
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
        $script = <<<'LUA'
local ids = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', ARGV[1], 'LIMIT', 0, 1000)
local count = 0
for _, id in ipairs(ids) do
  local payload = redis.call('HGET', KEYS[1], id)
  if payload then
    local envelope = cjson.decode(payload)
    local attempt = tonumber(envelope.attempt or 0)
    local failure = cjson.encode({attempt=attempt, failed_at_ms=tonumber(ARGV[1]), type=ARGV[3]})
    redis.call('HSET', KEYS[5], id, failure)
    if attempt >= tonumber(ARGV[2]) then
      redis.call('ZADD', KEYS[6], ARGV[1], id)
    else
      envelope.available_at_ms = tonumber(ARGV[1])
      redis.call('HSET', KEYS[1], id, cjson.encode(envelope))
      redis.call('ZADD', KEYS[tonumber(envelope.message.priority or 0) + 7], ARGV[1], id)
    end
  end
  redis.call('ZREM', KEYS[3], id); redis.call('HDEL', KEYS[4], id)
  count = count + 1
end
return count
LUA;
        return $this->integerResult($this->eval($script, [$keys['messages'], $keys['idempotency'], $keys['leases'], $keys['tokens'],
            $keys['failures'], $keys['dead'], ...$keys['ready'], (string) Timestamp::toMilliseconds($now),
            (string) $maxAttempts, LeaseExpiredException::class], 16));
    }

    public function listFailed(string $queue = 'default', int $limit = 100): array
    {
        $this->registerQueue($queue);
        if ($limit < 1 || $limit > 1_000) {
            throw new QueueDriverException('Failed message limit must be between 1 and 1000.');
        }
        $keys = $this->keys($queue);
        $script = <<<'LUA'
local ids = redis.call('ZREVRANGE', KEYS[2], 0, tonumber(ARGV[1]) - 1)
local result = {}
for _, id in ipairs(ids) do
  local payload = redis.call('HGET', KEYS[1], id)
  local failure = redis.call('HGET', KEYS[3], id)
  if payload and failure then table.insert(result, id); table.insert(result, payload); table.insert(result, failure) end
end
return result
LUA;
        $rows = $this->eval($script, [$keys['messages'], $keys['dead'], $keys['failures'], (string) $limit], 3);
        if (!is_array($rows) || count($rows) % 3 !== 0) {
            throw new QueueDriverException('Redis failed queue returned malformed data.');
        }
        $items = [];
        for ($index = 0; $index < count($rows); $index += 3) {
            try {
                if (!is_string($rows[$index + 1]) || !is_string($rows[$index + 2])) {
                    throw new InvalidMessageException('Malformed failed queue record.');
                }
                $envelope = $this->codec->decode($rows[$index + 1]);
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
        $script = <<<'LUA'
local id = ARGV[1]
if not redis.call('ZSCORE', KEYS[3], id) then return 0 end
local payload = redis.call('HGET', KEYS[1], id)
if not payload then return 0 end
local envelope = cjson.decode(payload)
envelope.attempt = 0
envelope.available_at_ms = tonumber(ARGV[2])
local priority = tonumber(envelope.message.priority or 0)
redis.call('HSET', KEYS[1], id, cjson.encode(envelope)); redis.call('HDEL', KEYS[2], id)
redis.call('ZREM', KEYS[3], id); redis.call('ZADD', KEYS[4 + priority], ARGV[2], id)
return 1
LUA;
        return $this->integerResult($this->eval($script, [$keys['messages'], $keys['failures'], $keys['dead'], ...$keys['ready'],
            $messageId, (string) Timestamp::toMilliseconds($availableAt)], 13)) === 1;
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

    /** @return array{messages: string, idempotency: string, leases: string, tokens: string, failures: string, dead: string, ready: list<string>} */
    private function keys(string $queue): array
    {
        QueueNames::assertValid($queue);
        $root = 'gouveatech:queues:{' . $this->namespace . ':' . $queue . '}:';
        $ready = [];
        for ($priority = 0; $priority <= 9; $priority++) {
            $ready[] = $root . 'ready:' . $priority;
        }
        return ['messages' => $root . 'messages', 'idempotency' => $root . 'idempotency', 'leases' => $root . 'leases',
            'tokens' => $root . 'tokens', 'failures' => $root . 'failures', 'dead' => $root . 'dead', 'ready' => $ready];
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
