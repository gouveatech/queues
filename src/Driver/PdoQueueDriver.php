<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Driver;

use DateTimeImmutable;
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
use PDO;
use PDOException;

/**
 * PDO storage with atomic leases; delivery is at-least-once when handlers outlive a lease.
 *
 * The stored payload is the envelope as enqueued and is never rewritten: the columns `attempt` and
 * `available_at_ms` are authoritative, so lease, retry and recovery transitions are single guarded UPDATEs
 * that never decode JSON. A row whose payload cannot be decoded at reservation is quarantined with the
 * status `invalid` instead of blocking the queue.
 */
final class PdoQueueDriver implements QueueDriverInterface
{
    /** Status of quarantined rows: kept for inspection, never delivered. */
    public const STATUS_INVALID = 'invalid';

    /** Attempts of one internal transaction that hits a deadlock, a serialization failure or a busy database. */
    private const TRANSACTION_ATTEMPTS = 3;

    /** Undecodable rows one reservation may quarantine before it gives up for this call. */
    private const QUARANTINE_BUDGET = 64;

    private readonly string $table;
    private readonly string $quote;
    private readonly string $driverName;
    private readonly EnvelopeCodec $codec;

    public function __construct(private readonly PDO $pdo, string $tablePrefix = 'gtq_', ?EnvelopeCodec $codec = null)
    {
        $driverName = $pdo->getAttribute(PDO::ATTR_DRIVER_NAME);
        if (!is_string($driverName)) {
            throw new QueueDriverException('PDO database driver name is unavailable.');
        }
        $this->driverName = $driverName;
        if (!in_array($this->driverName, ['sqlite', 'mysql', 'pgsql'], true)) {
            throw new QueueDriverException('PDO queue storage supports SQLite, MySQL, and PostgreSQL only.');
        }
        $this->table = PdoQueueSchema::tableName($tablePrefix);
        $this->quote = $this->driverName === 'mysql' ? '`' : '"';
        $this->codec = $codec ?? new EnvelopeCodec();
        $this->pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
    }

    public function mode(): DriverMode
    {
        return DriverMode::PERSISTENT;
    }

    /**
     * May run inside the caller's transaction: the row then commits or rolls back with it. A duplicate
     * idempotency key never aborts that transaction (PostgreSQL uses ON CONFLICT DO NOTHING).
     */
    public function enqueue(Envelope $envelope): EnqueueResult
    {
        $message = $envelope->message;
        $idempotencyHash = IdempotencyKey::fingerprint($message);
        $conflict = $this->driverName === 'mysql' ? '' : ' ON CONFLICT DO NOTHING';
        try {
            $statement = $this->pdo->prepare('INSERT INTO ' . $this->tableSql() . ' '
                . '(message_id, queue_name, payload, status, priority, available_at_ms, created_at_ms, attempt, idempotency_hash) '
                . 'VALUES (:id, :queue, :payload, :status, :priority, :available, :created, :attempt, :idem)' . $conflict);
            $statement->execute([
                'id' => $message->id, 'queue' => $message->queue, 'payload' => $this->codec->encode($envelope), 'status' => 'ready',
                'priority' => $message->priority, 'available' => Timestamp::toMilliseconds($envelope->availableAt),
                'created' => Timestamp::toMilliseconds($envelope->createdAt), 'attempt' => $envelope->attempt, 'idem' => $idempotencyHash,
            ]);
            if ($statement->rowCount() === 1) {
                return new EnqueueResult($message->id, false);
            }
        } catch (PDOException $failure) {
            if (!$this->isUniqueViolation($failure)) {
                throw new QueueDriverException('PDO queue enqueue failed. Check the schema and database availability.');
            }
        }
        if ($idempotencyHash !== null) {
            try {
                $lookup = $this->pdo->prepare('SELECT message_id FROM ' . $this->tableSql()
                    . ' WHERE queue_name = :queue AND idempotency_hash = :idem');
                $lookup->execute(['queue' => $message->queue, 'idem' => $idempotencyHash]);
                $existing = $lookup->fetchColumn();
                if (is_string($existing)) {
                    return new EnqueueResult($existing, true);
                }
            } catch (PDOException) {
                throw new QueueDriverException('PDO queue enqueue failed. Check the schema and database availability.');
            }
        }
        throw new QueueDriverException('A message with this ID already exists in the PDO queue.');
    }

    /**
     * Must not run inside a transaction open on the same connection: the reservation commits on its own, so the
     * lease is visible to other workers at once and the caller's work is never committed or rolled back by it.
     */
    public function reserve(string $queue, string $ownerToken, DateTimeImmutable $now, DateTimeImmutable $leaseUntil, ?string $messageId = null): ?Lease
    {
        QueueNames::assertValid($queue);
        $nowMs = Timestamp::toMilliseconds($now);
        $leaseUntilMs = Timestamp::toMilliseconds($leaseUntil);
        if ($leaseUntilMs <= $nowMs || preg_match('/\A[a-f0-9]{48}\z/D', $ownerToken) !== 1) {
            throw new QueueDriverException('Lease reservation parameters are invalid.');
        }
        for ($quarantined = 0; $quarantined < self::QUARANTINE_BUDGET; $quarantined++) {
            $outcome = $this->transactional(
                fn (): Lease|bool => $this->reserveOnce($queue, $ownerToken, $now, $nowMs, $leaseUntil, $leaseUntilMs, $messageId),
                'PDO queue reservation failed. Check database availability and schema.',
            );
            if ($outcome instanceof Lease) {
                return $outcome;
            }
            if ($outcome === false || $messageId !== null) {
                return null;
            }
        }

        return null;
    }

    public function acknowledge(Lease $lease, DateTimeImmutable $now): void
    {
        try {
            $statement = $this->pdo->prepare('DELETE FROM ' . $this->tableSql()
                . ' WHERE message_id = :id AND status = :leased AND lease_token = :token AND lease_until_ms > :now');
            $statement->execute(['id' => $lease->envelope->message->id, 'leased' => 'leased', 'token' => $lease->tokenForDriver(),
                'now' => Timestamp::toMilliseconds($now)]);
            if ($statement->rowCount() !== 1) {
                throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
            }
        } catch (PDOException) {
            throw new QueueDriverException('PDO queue acknowledgement failed.');
        }
    }

    public function renew(Lease $lease, DateTimeImmutable $leaseUntil, DateTimeImmutable $now): Lease
    {
        $nowMs = Timestamp::toMilliseconds($now);
        $untilMs = Timestamp::toMilliseconds($leaseUntil);
        if ($untilMs <= $nowMs) {
            throw new QueueDriverException('A renewed lease must end after the current time.');
        }
        try {
            $statement = $this->pdo->prepare('UPDATE ' . $this->tableSql() . ' SET lease_until_ms = :until '
                . 'WHERE message_id = :id AND status = :leased AND lease_token = :token AND lease_until_ms > :now');
            $statement->execute(['until' => $untilMs, 'id' => $lease->envelope->message->id, 'leased' => 'leased',
                'token' => $lease->tokenForDriver(), 'now' => $nowMs]);
            if ($statement->rowCount() !== 1 && !$this->stillOwned($lease, $untilMs)) {
                throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
            }
        } catch (PDOException) {
            throw new QueueDriverException('PDO queue lease renewal failed.');
        }

        return new Lease($lease->envelope, $lease->tokenForDriver(), $leaseUntil);
    }

    public function release(Lease $lease, DateTimeImmutable $availableAt, FailureRecord $failure, DateTimeImmutable $now): void
    {
        try {
            $statement = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = :ready, available_at_ms = :available, lease_token = NULL, lease_until_ms = NULL, '
                . 'failure_type = :failure_type, failure_at_ms = :failure_at, failure_attempt = :failure_attempt '
                . 'WHERE message_id = :id AND status = :leased AND lease_token = :token AND lease_until_ms > :now');
            $statement->execute(['ready' => 'ready', 'available' => Timestamp::toMilliseconds($availableAt),
                'failure_type' => $failure->type, 'failure_at' => Timestamp::toMilliseconds($failure->failedAt),
                'failure_attempt' => $failure->attempt, 'id' => $lease->envelope->message->id, 'leased' => 'leased',
                'token' => $lease->tokenForDriver(), 'now' => Timestamp::toMilliseconds($now)]);
            if ($statement->rowCount() !== 1) {
                throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
            }
        } catch (PDOException) {
            throw new QueueDriverException('PDO queue release failed.');
        }
    }

    public function fail(Lease $lease, FailureRecord $failure, DateTimeImmutable $now): void
    {
        try {
            $statement = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = :failed, lease_token = NULL, lease_until_ms = NULL, failure_type = :failure_type, '
                . 'failure_at_ms = :failure_at, failure_attempt = :failure_attempt '
                . 'WHERE message_id = :id AND status = :leased AND lease_token = :token AND lease_until_ms > :now');
            $statement->execute(['failed' => 'failed', 'failure_type' => $failure->type,
                'failure_at' => Timestamp::toMilliseconds($failure->failedAt), 'failure_attempt' => $failure->attempt,
                'id' => $lease->envelope->message->id, 'leased' => 'leased', 'token' => $lease->tokenForDriver(),
                'now' => Timestamp::toMilliseconds($now)]);
            if ($statement->rowCount() !== 1) {
                throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
            }
        } catch (PDOException) {
            throw new QueueDriverException('PDO queue dead-letter update failed.');
        }
    }

    /** One set-based UPDATE: concurrent recoveries never recover the same lease twice and nothing is decoded. */
    public function recoverExpired(DateTimeImmutable $now, int $maxAttempts): int
    {
        if ($maxAttempts < 1 || $maxAttempts > 100) {
            throw new QueueDriverException('Maximum attempts must be between 1 and 100.');
        }
        $nowMs = Timestamp::toMilliseconds($now);

        return $this->retrying(function () use ($nowMs, $maxAttempts): int {
            $statement = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = CASE WHEN attempt >= :max_status THEN :failed ELSE :ready END, '
                . 'available_at_ms = CASE WHEN attempt >= :max_available THEN available_at_ms ELSE :now_available END, '
                . 'lease_token = NULL, lease_until_ms = NULL, failure_type = :failure_type, failure_at_ms = :failure_at, '
                . 'failure_attempt = attempt WHERE status = :leased AND lease_until_ms <= :now');
            $statement->execute(['max_status' => $maxAttempts, 'failed' => 'failed', 'ready' => 'ready',
                'max_available' => $maxAttempts, 'now_available' => $nowMs, 'failure_type' => LeaseExpiredException::class,
                'failure_at' => $nowMs, 'leased' => 'leased', 'now' => $nowMs]);

            return $statement->rowCount();
        }, 'PDO queue lease recovery failed.');
    }

    public function listFailed(string $queue = 'default', int $limit = 100): array
    {
        QueueNames::assertValid($queue);
        if ($limit < 1 || $limit > 1_000) {
            throw new QueueDriverException('Failed message limit must be between 1 and 1000.');
        }
        try {
            $statement = $this->pdo->prepare('SELECT message_id, queue_name, payload, attempt, available_at_ms, failure_type, failure_at_ms, '
                . 'failure_attempt FROM ' . $this->tableSql()
                . ' WHERE status = :failed AND queue_name = :queue ORDER BY failure_at_ms DESC, message_id DESC LIMIT ' . $limit);
            $statement->execute(['failed' => 'failed', 'queue' => $queue]);
            $items = [];
            foreach ($statement->fetchAll(PDO::FETCH_ASSOC) as $row) {
                if (!is_array($row)) {
                    throw new QueueDriverException('PDO failed queue returned malformed rows.');
                }
                $items[] = new FailedMessage($this->storedEnvelope($row), new FailureRecord($this->rowInteger($row, 'failure_attempt'),
                    Timestamp::fromMilliseconds($this->rowInteger($row, 'failure_at_ms')), $this->rowString($row, 'failure_type')));
            }
            return $items;
        } catch (InvalidMessageException) {
            throw new QueueDriverException('PDO failed queue contains invalid stored metadata.');
        } catch (PDOException) {
            throw new QueueDriverException('PDO failed queue lookup failed.');
        }
    }

    /** One guarded UPDATE: of two concurrent retries of the same message exactly one succeeds. */
    public function retryFailed(string $messageId, DateTimeImmutable $availableAt, string $queue = 'default'): bool
    {
        QueueNames::assertValid($queue);
        try {
            $update = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = :ready, attempt = 0, available_at_ms = :available, lease_token = NULL, '
                . 'lease_until_ms = NULL, failure_type = NULL, failure_at_ms = NULL, failure_attempt = NULL '
                . 'WHERE message_id = :id AND status = :failed AND queue_name = :queue');
            $update->execute(['ready' => 'ready', 'available' => Timestamp::toMilliseconds($availableAt), 'id' => $messageId,
                'failed' => 'failed', 'queue' => $queue]);
            return $update->rowCount() === 1;
        } catch (PDOException) {
            throw new QueueDriverException('PDO failed queue retry failed.');
        }
    }

    /** MySQL counts changed rows only: a renewal to the stored deadline matches the row without changing it. */
    private function stillOwned(Lease $lease, int $untilMs): bool
    {
        $statement = $this->pdo->prepare('SELECT COUNT(*) FROM ' . $this->tableSql()
            . ' WHERE message_id = :id AND status = :leased AND lease_token = :token AND lease_until_ms = :until');
        $statement->execute(['id' => $lease->envelope->message->id, 'leased' => 'leased', 'token' => $lease->tokenForDriver(), 'until' => $untilMs]);

        return (int) $statement->fetchColumn() === 1;
    }

    /** @return Lease|bool a lease, false when nothing is ready, true when a row was quarantined */
    private function reserveOnce(string $queue, string $ownerToken, DateTimeImmutable $now, int $nowMs, DateTimeImmutable $leaseUntil,
        int $leaseUntilMs, ?string $messageId): Lease|bool
    {
        $sql = 'SELECT message_id, queue_name, payload, attempt, available_at_ms FROM ' . $this->tableSql()
            . ' WHERE status = :status AND queue_name = :queue AND available_at_ms <= :now';
        $parameters = ['status' => 'ready', 'queue' => $queue, 'now' => $nowMs];
        if ($messageId !== null) {
            $sql .= ' AND message_id = :message_id';
            $parameters['message_id'] = $messageId;
        }
        $sql .= ' ORDER BY priority DESC, available_at_ms ASC, created_at_ms ASC, message_id ASC LIMIT 1';
        if ($this->driverName !== 'sqlite') {
            $sql .= ' FOR UPDATE SKIP LOCKED';
        }
        $select = $this->pdo->prepare($sql);
        $select->execute($parameters);
        $row = $select->fetch(PDO::FETCH_ASSOC);
        $select->closeCursor();
        if (!is_array($row)) {
            return false;
        }
        $id = $this->rowString($row, 'message_id');
        try {
            $reserved = $this->storedEnvelope($row)->reservedAt($now);
        } catch (InvalidMessageException|QueueDriverException) {
            $quarantine = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = :invalid, failure_type = :failure_type, failure_at_ms = :failure_at, failure_attempt = attempt '
                . 'WHERE message_id = :id AND status = :ready');
            $quarantine->execute(['invalid' => self::STATUS_INVALID, 'failure_type' => InvalidMessageException::class,
                'failure_at' => $nowMs, 'id' => $id, 'ready' => 'ready']);

            return true;
        }
        $update = $this->pdo->prepare('UPDATE ' . $this->tableSql()
            . ' SET status = :leased, attempt = :attempt, lease_token = :token, lease_until_ms = :until '
            . 'WHERE message_id = :id AND status = :ready');
        $update->execute(['leased' => 'leased', 'attempt' => $reserved->attempt, 'token' => $ownerToken, 'until' => $leaseUntilMs,
            'id' => $id, 'ready' => 'ready']);
        if ($update->rowCount() !== 1) {
            throw new QueueDriverException('PDO queue reservation lost its atomic update.');
        }

        return new Lease($reserved, $ownerToken, $leaseUntil);
    }

    /**
     * The envelope of a row: the immutable stored payload with the authoritative attempt and availability
     * columns. A payload that does not belong to its row (another ID or queue) is rejected as tampered.
     *
     * @param array<array-key, mixed> $row
     */
    private function storedEnvelope(array $row): Envelope
    {
        $payload = $row['payload'] ?? null;
        if (!is_string($payload)) {
            throw new InvalidMessageException('Stored payload is not text.');
        }
        $envelope = $this->codec->decode($payload);
        if ($envelope->message->id !== $this->rowString($row, 'message_id') || $envelope->message->queue !== $this->rowString($row, 'queue_name')) {
            throw new InvalidMessageException('Stored payload does not belong to its row.');
        }

        return $envelope->rescheduled(Timestamp::fromMilliseconds($this->rowInteger($row, 'available_at_ms')), $this->rowInteger($row, 'attempt'));
    }

    /**
     * Run $operation in a transaction this driver opens and owns, retrying deadlocks and serialization
     * failures. A transaction already open on the connection is refused and left untouched.
     *
     * @template T
     * @param callable(): T $operation
     * @return T
     */
    private function transactional(callable $operation, string $error): mixed
    {
        if ($this->pdo->inTransaction()) {
            throw new QueueDriverException('PDO queue reservation must not run inside an open transaction on the same connection. '
                . 'Use a dedicated connection for workers.');
        }
        for ($attempt = 1; ; $attempt++) {
            try {
                if ($this->driverName === 'sqlite') {
                    $this->pdo->exec('BEGIN IMMEDIATE');
                } else {
                    if ($this->driverName === 'mysql') {
                        // REPEATABLE READ would add gap locks to the locking read, so a worker marking its own row
                        // leased would wait for every other reservation in flight. Applies to this transaction only.
                        $this->pdo->exec('SET TRANSACTION ISOLATION LEVEL READ COMMITTED');
                    }
                    $this->pdo->beginTransaction();
                }
            } catch (PDOException $failure) {
                if ($attempt < self::TRANSACTION_ATTEMPTS && $this->isTransient($failure)) {
                    continue;
                }
                throw new QueueDriverException($error);
            }
            try {
                $result = $operation();
                $this->commit();

                return $result;
            } catch (PDOException $failure) {
                $this->rollback();
                if ($attempt < self::TRANSACTION_ATTEMPTS && $this->isTransient($failure)) {
                    continue;
                }
                throw new QueueDriverException($error);
            } catch (InvalidMessageException) {
                $this->rollback();
                throw new QueueDriverException('PDO queue contains invalid stored metadata.');
            } catch (\Throwable $failure) {
                $this->rollback();
                throw $failure;
            }
        }
    }

    /**
     * Run one autocommit statement, retrying deadlocks. Inside a caller's transaction it runs once: a deadlock
     * there has already rolled the caller's work back, which only the caller can handle.
     *
     * @template T
     * @param callable(): T $operation
     * @return T
     */
    private function retrying(callable $operation, string $error): mixed
    {
        $attempts = $this->pdo->inTransaction() ? 1 : self::TRANSACTION_ATTEMPTS;
        for ($attempt = 1; ; $attempt++) {
            try {
                return $operation();
            } catch (PDOException $failure) {
                if ($attempt < $attempts && $this->isTransient($failure)) {
                    continue;
                }
                throw new QueueDriverException($error);
            }
        }
    }

    /** Deadlock, serialization failure, lock wait timeout or a busy SQLite database. */
    private function isTransient(PDOException $failure): bool
    {
        $state = $failure->errorInfo[0] ?? (is_string($failure->getCode()) ? $failure->getCode() : null);
        $code = $failure->errorInfo[1] ?? null;
        if (in_array($state, ['40001', '40P01'], true)) {
            return true;
        }
        if ($this->driverName === 'mysql') {
            return in_array($code, [1205, 1213], true);
        }

        return $this->driverName === 'sqlite' && in_array($code, [5, 6], true);
    }

    private function isUniqueViolation(PDOException $failure): bool
    {
        $state = $failure->errorInfo[0] ?? (is_string($failure->getCode()) ? $failure->getCode() : null);

        return $state === '23000' || $state === '23505';
    }

    private function tableSql(): string
    {
        return $this->quote . $this->table . $this->quote;
    }

    /** @param array<array-key, mixed> $row */
    private function rowString(array $row, string $key): string
    {
        $value = $row[$key] ?? null;
        if (!is_string($value)) {
            throw new QueueDriverException('PDO queue returned malformed string metadata.');
        }
        return $value;
    }

    /** @param array<array-key, mixed> $row */
    private function rowInteger(array $row, string $key): int
    {
        $value = $row[$key] ?? null;
        if (is_int($value)) {
            return $value;
        }
        if (is_string($value) && preg_match('/\A-?[0-9]{1,18}\z/D', $value) === 1) {
            return (int) $value;
        }
        throw new QueueDriverException('PDO queue returned malformed integer metadata.');
    }

    private function commit(): void
    {
        if ($this->driverName === 'sqlite') {
            $this->pdo->exec('COMMIT');
        } else {
            $this->pdo->commit();
        }
    }

    /** Only ever called for a transaction this driver began. */
    private function rollback(): void
    {
        try {
            if ($this->driverName === 'sqlite') {
                $this->pdo->exec('ROLLBACK');
            } elseif ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
        } catch (PDOException) {
            // Preserve the safe queue error that caused rollback.
        }
    }
}
