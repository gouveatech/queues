<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Driver;

use GouveaTech\Queues\Exception\QueueDriverException;
use PDO;
use PDOException;

/**
 * Explicit schema installer. Applications should version this DDL with their own migrations.
 * Statuses: ready, leased, failed (dead letter) and invalid (quarantined, undecodable payload).
 */
final class PdoQueueSchema
{
    /**
     * Matches the reservation ORDER BY exactly, so a locking read walks the index in delivery order and stops at
     * the first unlocked row. With any other order MySQL sorts the candidates and locks every one it scanned,
     * and concurrent workers using SKIP LOCKED then see a falsely empty queue.
     */
    private const READY_COLUMNS = '(status, queue_name, priority DESC, available_at_ms, created_at_ms, message_id)';

    public static function install(PDO $pdo, string $tablePrefix = 'gtq_'): void
    {
        $driver = $pdo->getAttribute(PDO::ATTR_DRIVER_NAME);
        if (!is_string($driver)) {
            throw new QueueDriverException('PDO database driver name is unavailable.');
        }
        if (!in_array($driver, ['sqlite', 'mysql', 'pgsql'], true)) {
            throw new QueueDriverException('PDO queue storage supports SQLite, MySQL, and PostgreSQL only.');
        }
        self::assertPrefix($tablePrefix);
        $quote = $driver === 'mysql' ? '`' : '"';
        $table = $quote . $tablePrefix . 'messages' . $quote;
        $text = $driver === 'mysql' ? 'LONGTEXT' : 'TEXT';
        $common = "message_id CHAR(36) NOT NULL PRIMARY KEY, queue_name VARCHAR(63) NOT NULL, payload {$text} NOT NULL, "
            . "status VARCHAR(10) NOT NULL, priority SMALLINT NOT NULL, available_at_ms BIGINT NOT NULL, created_at_ms BIGINT NOT NULL, "
            . 'attempt INTEGER NOT NULL, lease_token CHAR(48) NULL, lease_until_ms BIGINT NULL, idempotency_hash CHAR(64) NULL, '
            . 'failure_type VARCHAR(191) NULL, failure_at_ms BIGINT NULL, failure_attempt INTEGER NULL';
        $indexes = $driver === 'mysql'
            ? ', INDEX ' . $quote . $tablePrefix . 'ready_idx' . $quote . ' ' . self::READY_COLUMNS . ', '
                . 'INDEX ' . $quote . $tablePrefix . 'lease_idx' . $quote . ' (status, lease_until_ms), '
                . 'INDEX ' . $quote . $tablePrefix . 'failed_idx' . $quote . ' (status, queue_name, failure_at_ms), '
                . 'UNIQUE KEY ' . $quote . $tablePrefix . 'idem_uq' . $quote . ' (queue_name, idempotency_hash)'
            : '';
        try {
            $pdo->exec('CREATE TABLE IF NOT EXISTS ' . $table . ' (' . $common . $indexes . ')');
            if ($driver !== 'mysql') {
                $pdo->exec('CREATE INDEX IF NOT EXISTS ' . $quote . $tablePrefix . 'ready_idx' . $quote . ' ON ' . $table
                    . ' ' . self::READY_COLUMNS);
                $pdo->exec('CREATE INDEX IF NOT EXISTS ' . $quote . $tablePrefix . 'lease_idx' . $quote . ' ON ' . $table
                    . ' (status, lease_until_ms)');
                $pdo->exec('CREATE INDEX IF NOT EXISTS ' . $quote . $tablePrefix . 'failed_idx' . $quote . ' ON ' . $table
                    . ' (status, queue_name, failure_at_ms)');
                $pdo->exec('CREATE UNIQUE INDEX IF NOT EXISTS ' . $quote . $tablePrefix . 'idem_uq' . $quote . ' ON ' . $table
                    . ' (queue_name, idempotency_hash)');
            }
        } catch (PDOException) {
            throw new QueueDriverException('Could not install the PDO queue schema. Check database permissions and migration state.');
        }
    }

    public static function tableName(string $tablePrefix = 'gtq_'): string
    {
        self::assertPrefix($tablePrefix);
        return $tablePrefix . 'messages';
    }

    private static function assertPrefix(string $tablePrefix): void
    {
        if (preg_match('/\A[a-zA-Z_][a-zA-Z0-9_]{0,19}\z/D', $tablePrefix) !== 1) {
            throw new QueueDriverException('PDO queue table prefix must be a short SQL identifier.');
        }
    }
}
