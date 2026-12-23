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

/** PDO storage with atomic leases; delivery is at-least-once when handlers outlive a lease. */
final class PdoQueueDriver implements QueueDriverInterface
{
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

    public function enqueue(Envelope $envelope): EnqueueResult
    {
        $message = $envelope->message;
        $idempotencyHash = IdempotencyKey::fingerprint($message);
        try {
            $statement = $this->pdo->prepare('INSERT INTO ' . $this->tableSql() . ' '
                . '(message_id, queue_name, payload, status, priority, available_at_ms, created_at_ms, attempt, idempotency_hash) '
                . 'VALUES (:id, :queue, :payload, :status, :priority, :available, :created, :attempt, :idem)');
            $statement->execute([
                'id' => $message->id, 'queue' => $message->queue, 'payload' => $this->codec->encode($envelope), 'status' => 'ready',
                'priority' => $message->priority, 'available' => Timestamp::toMilliseconds($envelope->availableAt),
                'created' => Timestamp::toMilliseconds($envelope->createdAt), 'attempt' => $envelope->attempt, 'idem' => $idempotencyHash,
            ]);
        } catch (PDOException) {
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
                    // The generic error below intentionally omits database text and values.
                }
            }
            throw new QueueDriverException('PDO queue enqueue failed. Check the schema and database availability.');
        }

        return new EnqueueResult($message->id, false);
    }

    public function reserve(string $queue, string $ownerToken, DateTimeImmutable $now, DateTimeImmutable $leaseUntil, ?string $messageId = null): ?Lease
    {
        QueueNames::assertValid($queue);
        $nowMs = Timestamp::toMilliseconds($now);
        $leaseUntilMs = Timestamp::toMilliseconds($leaseUntil);
        if ($leaseUntilMs <= $nowMs || preg_match('/\A[a-f0-9]{48}\z/D', $ownerToken) !== 1) {
            throw new QueueDriverException('Lease reservation parameters are invalid.');
        }
        try {
            if ($this->driverName === 'sqlite') {
                $this->pdo->exec('BEGIN IMMEDIATE');
            } else {
                $this->pdo->beginTransaction();
            }
            $sql = 'SELECT message_id, payload FROM ' . $this->tableSql()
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
            if (!is_array($row)) {
                $this->commit();
                return null;
            }
            $envelope = $this->decodeEnvelope($row['payload']);
            $reserved = $envelope->reservedAt($now);
            $update = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = :leased, payload = :payload, attempt = :attempt, lease_token = :token, lease_until_ms = :until '
                . 'WHERE message_id = :id AND status = :ready');
            $update->execute(['leased' => 'leased', 'payload' => $this->codec->encode($reserved), 'attempt' => $reserved->attempt,
                'token' => $ownerToken, 'until' => $leaseUntilMs, 'id' => $row['message_id'], 'ready' => 'ready']);
            if ($update->rowCount() !== 1) {
                throw new QueueDriverException('PDO queue reservation lost its atomic update.');
            }
            $this->commit();
            return new Lease($reserved, $ownerToken, $leaseUntil);
        } catch (InvalidMessageException $failure) {
            $this->rollback();
            throw new QueueDriverException('PDO queue contains an invalid stored message. Repair or quarantine the row before processing.');
        } catch (PDOException) {
            $this->rollback();
            throw new QueueDriverException('PDO queue reservation failed. Check database availability and schema.');
        } catch (QueueDriverException $failure) {
            $this->rollback();
            throw $failure;
        }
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

    public function release(Lease $lease, DateTimeImmutable $availableAt, FailureRecord $failure, DateTimeImmutable $now): void
    {
        $envelope = $lease->envelope->rescheduled($availableAt, $lease->envelope->attempt);
        try {
            $statement = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = :ready, payload = :payload, available_at_ms = :available, lease_token = NULL, lease_until_ms = NULL, '
                . 'failure_type = :failure_type, failure_at_ms = :failure_at, failure_attempt = :failure_attempt '
                . 'WHERE message_id = :id AND status = :leased AND lease_token = :token AND lease_until_ms > :now');
            $statement->execute(['ready' => 'ready', 'payload' => $this->codec->encode($envelope),
                'available' => Timestamp::toMilliseconds($availableAt), 'failure_type' => $failure->type,
                'failure_at' => Timestamp::toMilliseconds($failure->failedAt), 'failure_attempt' => $failure->attempt,
                'id' => $envelope->message->id, 'leased' => 'leased', 'token' => $lease->tokenForDriver(), 'now' => Timestamp::toMilliseconds($now)]);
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

    public function recoverExpired(DateTimeImmutable $now, int $maxAttempts): int
    {
        if ($maxAttempts < 1 || $maxAttempts > 100) {
            throw new QueueDriverException('Maximum attempts must be between 1 and 100.');
        }
        $nowMs = Timestamp::toMilliseconds($now);
        try {
            if ($this->driverName === 'sqlite') {
                $this->pdo->exec('BEGIN IMMEDIATE');
            } else {
                $this->pdo->beginTransaction();
            }
            $sql = 'SELECT message_id, payload, lease_token FROM ' . $this->tableSql()
                . ' WHERE status = :leased AND lease_until_ms <= :now ORDER BY lease_until_ms ASC LIMIT 1000';
            if ($this->driverName !== 'sqlite') {
                $sql .= ' FOR UPDATE SKIP LOCKED';
            }
            $select = $this->pdo->prepare($sql);
            $select->execute(['leased' => 'leased', 'now' => $nowMs]);
            $rows = $select->fetchAll(PDO::FETCH_ASSOC);
            $update = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = :status, payload = :payload, available_at_ms = :available, lease_token = NULL, lease_until_ms = NULL, '
                . 'failure_type = :failure_type, failure_at_ms = :failure_at, failure_attempt = :failure_attempt '
                . 'WHERE message_id = :id AND status = :leased AND lease_token = :token AND lease_until_ms <= :now');
            $recovered = 0;
            foreach ($rows as $row) {
                if (!is_array($row)) {
                    throw new QueueDriverException('PDO lease recovery returned malformed rows.');
                }
                $envelope = $this->decodeEnvelope($this->rowString($row, 'payload'));
                $failed = $envelope->attempt >= $maxAttempts;
                $next = $failed ? $envelope : $envelope->rescheduled($now, $envelope->attempt);
                $failure = new FailureRecord($envelope->attempt, $now, LeaseExpiredException::class);
                $update->execute(['status' => $failed ? 'failed' : 'ready', 'payload' => $this->codec->encode($next),
                    'available' => Timestamp::toMilliseconds($next->availableAt), 'failure_type' => $failure->type,
                    'failure_at' => $nowMs, 'failure_attempt' => $failure->attempt, 'id' => $this->rowString($row, 'message_id'),
                    'leased' => 'leased', 'token' => $this->rowString($row, 'lease_token'), 'now' => $nowMs]);
                $recovered += $update->rowCount();
            }
            $this->commit();
            return $recovered;
        } catch (InvalidMessageException) {
            $this->rollback();
            throw new QueueDriverException('PDO queue contains an invalid stored message during lease recovery.');
        } catch (PDOException) {
            $this->rollback();
            throw new QueueDriverException('PDO queue lease recovery failed.');
        } catch (QueueDriverException $failure) {
            $this->rollback();
            throw $failure;
        }
    }

    public function listFailed(string $queue = 'default', int $limit = 100): array
    {
        QueueNames::assertValid($queue);
        if ($limit < 1 || $limit > 1_000) {
            throw new QueueDriverException('Failed message limit must be between 1 and 1000.');
        }
        try {
            $statement = $this->pdo->prepare('SELECT payload, failure_type, failure_at_ms, failure_attempt FROM ' . $this->tableSql()
                . ' WHERE status = :failed AND queue_name = :queue ORDER BY failure_at_ms DESC, message_id DESC LIMIT ' . $limit);
            $statement->execute(['failed' => 'failed', 'queue' => $queue]);
            $items = [];
            foreach ($statement->fetchAll(PDO::FETCH_ASSOC) as $row) {
                if (!is_array($row)) {
                    throw new QueueDriverException('PDO failed queue returned malformed rows.');
                }
                $envelope = $this->decodeEnvelope($this->rowString($row, 'payload'));
                $items[] = new FailedMessage($envelope, new FailureRecord($this->rowInteger($row, 'failure_attempt'),
                    Timestamp::fromMilliseconds($this->rowInteger($row, 'failure_at_ms')), $this->rowString($row, 'failure_type')));
            }
            return $items;
        } catch (InvalidMessageException) {
            throw new QueueDriverException('PDO failed queue contains invalid stored metadata.');
        } catch (PDOException) {
            throw new QueueDriverException('PDO failed queue lookup failed.');
        }
    }

    public function retryFailed(string $messageId, DateTimeImmutable $availableAt, string $queue = 'default'): bool
    {
        QueueNames::assertValid($queue);
        try {
            $select = $this->pdo->prepare('SELECT payload FROM ' . $this->tableSql() . ' WHERE message_id = :id AND status = :failed AND queue_name = :queue');
            $select->execute(['id' => $messageId, 'failed' => 'failed', 'queue' => $queue]);
            $payload = $select->fetchColumn();
            if (!is_string($payload)) {
                return false;
            }
            $envelope = $this->decodeEnvelope($payload)->rescheduled($availableAt, 0);
            $update = $this->pdo->prepare('UPDATE ' . $this->tableSql()
                . ' SET status = :ready, payload = :payload, attempt = 0, available_at_ms = :available, lease_token = NULL, '
                . 'lease_until_ms = NULL, failure_type = NULL, failure_at_ms = NULL, failure_attempt = NULL '
                . 'WHERE message_id = :id AND status = :failed AND queue_name = :queue');
            $update->execute(['ready' => 'ready', 'payload' => $this->codec->encode($envelope),
                'available' => Timestamp::toMilliseconds($availableAt), 'id' => $messageId, 'failed' => 'failed', 'queue' => $queue]);
            return $update->rowCount() === 1;
        } catch (InvalidMessageException) {
            throw new QueueDriverException('PDO failed queue contains an invalid stored message.');
        } catch (PDOException) {
            throw new QueueDriverException('PDO failed queue retry failed.');
        }
    }

    private function tableSql(): string
    {
        return $this->quote . $this->table . $this->quote;
    }

    private function decodeEnvelope(mixed $payload): Envelope
    {
        if (!is_string($payload)) {
            throw new InvalidMessageException('Stored payload is not text.');
        }
        return $this->codec->decode($payload);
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
        if (is_string($value) && preg_match('/\A-?[0-9]+\z/D', $value) === 1) {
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
