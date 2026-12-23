<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Integration;

use GouveaTech\Queues\Contract\QueueDriverInterface;
use GouveaTech\Queues\Driver\PdoQueueDriver;
use GouveaTech\Queues\Driver\PdoQueueSchema;
use GouveaTech\Queues\Driver\RedisQueueDriver;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\Tests\Support\DriverScenarios;
use GouveaTech\Queues\Tests\Support\HookPdo;
use PDO;
use PDOException;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use RuntimeException;

/** GT-FRAMEWORK-039: the audit scenarios against real MySQL 8.4, PostgreSQL 17 and Redis 7.4 services. */
final class PersistentDriversAuditTest extends TestCase
{
    use DriverScenarios;

    /** @var list<array{0: string, 1: string}> tables created by this test, dropped in tearDown */
    private array $tables = [];

    protected function tearDown(): void
    {
        foreach ($this->tables as [$name, $table]) {
            $this->pdo($name)->exec('DROP TABLE IF EXISTS ' . ($name === 'mysql' ? '`' . $table . '`' : '"' . $table . '"'));
        }
        $this->tables = [];
    }

    public function testSharedScenariosOnEveryPersistentDriver(): void
    {
        foreach ($this->targets() as $label => [$connect, $overwrite]) {
            $this->scenarioLeaseOwnershipRenewalAndRecovery($connect, 'audit', $label);
            $this->scenarioConcurrentDeadLetterAndRetry($connect, 'dead', $label);
            $this->scenarioPayloadFidelityAcrossTransitions($connect, 'fidelity', $label);
            $this->scenarioIdempotencyAndDuplicates($connect, 'idem', $label);
            $this->scenarioQuarantineOfCorruptMessages($connect, $overwrite, 'poison', $label);
            $this->scenarioHostileQueueNames($connect, $label);
        }
    }

    public function testCallerTransactionsOnMysqlAndPostgresql(): void
    {
        foreach (['mysql', 'pgsql'] as $name) {
            $prefix = $this->install($name);
            $this->scenarioCallerTransaction(fn (): PDO => $this->pdo($name), $prefix, 'caller', $name);
        }
    }

    /** Premise of F8: a plain duplicate INSERT aborts a PostgreSQL transaction, which ON CONFLICT DO NOTHING avoids. */
    public function testPostgresqlDuplicateInsertWouldAbortTheCallerTransaction(): void
    {
        $prefix = $this->install('pgsql');
        $pdo = $this->pdo('pgsql');
        $table = '"' . $prefix . 'messages"';
        $insert = 'INSERT INTO ' . $table . ' (message_id, queue_name, payload, status, priority, available_at_ms, created_at_ms, attempt) '
            . "VALUES ('00000000-0000-4000-8000-000000000001', 'premise', '{}', 'ready', 0, 0, 0, 0)";
        $pdo->exec($insert);
        $pdo->beginTransaction();
        try {
            $pdo->exec($insert);
            self::fail('The duplicate must fail.');
        } catch (PDOException) {
            // expected
        }
        try {
            $pdo->query('SELECT 1');
            self::fail('PostgreSQL keeps going after a failed statement only with ON CONFLICT.');
        } catch (PDOException $failure) {
            self::assertSame('25P02', $failure->errorInfo[0] ?? null, 'current transaction is aborted');
        }
        $pdo->rollBack();
        $pdo->beginTransaction();
        $pdo->exec($insert . ' ON CONFLICT DO NOTHING');
        $statement = $pdo->query('SELECT 1');
        self::assertNotFalse($statement, 'the transaction is still usable');
        self::assertSame(1, (int) $statement->fetchColumn());
        $pdo->rollBack();
    }

    /**
     * F7: while one worker holds the first candidate locked, another worker must get the next message, never a
     * falsely empty queue. The legacy index is the reproduction: on MySQL it made the locking read sort and lock
     * every candidate.
     */
    public function testLockedCandidateNeverMakesTheQueueLookEmpty(): void
    {
        foreach (['mysql', 'pgsql'] as $name) {
            self::assertSame([true, true], $this->lockedCandidateProbe($name, false), $name . ': both workers get a message');
        }
        $legacy = $this->lockedCandidateProbe('mysql', true);
        self::assertSame([true, false], $legacy, 'mysql with the P1 index: the second worker saw a falsely empty queue (reproduction)');
    }

    /** Premise of F5: re-encoding a payload with Redis cjson, as the P1 Lua scripts did, corrupts large numbers. */
    public function testRedisCjsonReencodingWouldCorruptNumbers(): void
    {
        $redis = $this->redis();
        $encoded = self::redisCall($redis, 'eval', 'return cjson.encode(cjson.decode(ARGV[1]))', ['{"n":123456789012345678,"f":0.1}'], 0);
        self::assertIsString($encoded);
        self::assertNotSame('{"n":123456789012345678,"f":0.1}', $encoded, 'cjson does not round-trip these numbers');
        $decoded = json_decode($encoded, true);
        self::assertIsArray($decoded);
        self::assertNotSame(123456789012345678, $decoded['n'] ?? null);
    }

    /** F6: an ID left in a ready set without payload or with broken meta never blocks the queue. */
    public function testRedisOrphansAndBrokenMetaNeverBlockTheQueue(): void
    {
        $redis = $this->redis();
        $namespace = 'orphan-' . bin2hex(random_bytes(6));
        $driver = new RedisQueueDriver($redis, $namespace, ['audit']);
        $root = 'gouveatech:queues:{' . $namespace . ':audit}:';
        $good = new Message('audit.job', ['n' => 1], 'audit', 0);
        $driver->enqueue(Envelope::initial($good, self::at()));
        $broken = new Message('audit.job', ['n' => 2], 'audit', 8);
        $driver->enqueue(Envelope::initial($broken, self::at()));
        self::redisCall($redis, 'eval', "redis.call('ZADD', KEYS[1], 0, 'orphan-id') redis.call('HSET', KEYS[2], ARGV[1], 'garbage') return 1",
            [$root . 'ready:9', $root . 'meta', $broken->id], 2);
        $lease = $driver->reserve('audit', self::token('a'), self::at(), self::at('+10 seconds'));
        self::assertSame($good->id, $lease?->envelope->message->id);
        self::assertSame(0, self::redisCall($redis, 'eval', "return redis.call('ZCARD', KEYS[1])", [$root . 'ready:9'], 1));
        self::assertSame(1, self::redisCall($redis, 'eval', "return redis.call('ZCARD', KEYS[1])", [$root . 'invalid'], 1));
        $driver->acknowledge($lease, self::at());
    }

    /** A process that never registered a queue still recovers its expired leases (persisted queue registry). */
    public function testRedisRecoveryCoversQueuesUnknownToTheProcess(): void
    {
        $redis = $this->redis();
        $namespace = 'registry-' . bin2hex(random_bytes(6));
        $producer = new RedisQueueDriver($redis, $namespace, []);
        $producer->enqueue(Envelope::initial(new Message('audit.job', [], 'reports'), self::at()));
        self::assertNotNull($producer->reserve('reports', self::token('a'), self::at(), self::at('+1 second')));
        $freshWorker = new RedisQueueDriver($this->redis(), $namespace, []);
        self::assertSame(1, $freshWorker->recoverExpired(self::at('+1 second'), 5));
    }

    public function testRealProcessesDrainWithoutDuplicates(): void
    {
        foreach (['mysql', 'pgsql'] as $name) {
            $prefix = $this->install($name);
            $this->scenarioProcessesDrainWithoutDuplicates(new PdoQueueDriver($this->pdo($name), $prefix), $this->pdoEnvironment($name, $prefix),
                'drain', $name, 6, 120);
        }
        $namespace = 'drain-' . bin2hex(random_bytes(6));
        $this->scenarioProcessesDrainWithoutDuplicates(new RedisQueueDriver($this->redis(), $namespace, ['drain']),
            $this->redisEnvironment($namespace), 'drain', 'redis', 6, 120);
    }

    public function testKilledWorkersNeverLoseMessages(): void
    {
        foreach (['mysql', 'pgsql'] as $name) {
            $prefix = $this->install($name);
            $this->scenarioKilledWorkers(new PdoQueueDriver($this->pdo($name), $prefix), $this->pdoEnvironment($name, $prefix), 'crash', $name, true);
        }
        $namespace = 'crash-' . bin2hex(random_bytes(6));
        $this->scenarioKilledWorkers(new RedisQueueDriver($this->redis(), $namespace, ['crash']), $this->redisEnvironment($namespace), 'crash', 'redis', false);
    }

    /** @return array{0: bool, 1: bool} whether the first and the second worker each got a message */
    private function lockedCandidateProbe(string $name, bool $legacyIndex): array
    {
        $prefix = $this->install($name);
        if ($legacyIndex) {
            $pdo = $this->pdo($name);
            $pdo->exec('DROP INDEX `' . $prefix . 'ready_idx` ON `' . $prefix . 'messages`');
            $pdo->exec('CREATE INDEX `' . $prefix . 'ready_idx` ON `' . $prefix . 'messages` (status, queue_name, available_at_ms, priority)');
        }
        $setup = new PdoQueueDriver($this->pdo($name), $prefix);
        for ($index = 0; $index < 20; $index++) {
            $setup->enqueue(Envelope::initial(new Message('audit.job', ['n' => $index], 'locks', $index % 10), self::at()));
        }
        $hooked = new HookPdo($this->dsn($name), $this->user($name), $this->password($name), [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
        $first = new PdoQueueDriver($hooked, $prefix);
        $second = new PdoQueueDriver($this->pdo($name), $prefix);
        $secondLease = null;
        $hooked->beforeReserveUpdate = function () use ($second, &$secondLease): void {
            $secondLease = $second->reserve('locks', self::token('b'), self::at(), self::at('+1 minute'));
        };
        $firstLease = $first->reserve('locks', self::token('a'), self::at(), self::at('+1 minute'));
        if ($firstLease !== null && $secondLease !== null) {
            self::assertNotSame($firstLease->envelope->message->id, $secondLease->envelope->message->id, $name . ': distinct messages');
        }

        return [$firstLease !== null, $secondLease !== null];
    }

    /** @return array<string, array{0: callable(): QueueDriverInterface, 1: callable(string, string): void}> */
    private function targets(): array
    {
        $targets = [];
        foreach (['mysql', 'pgsql'] as $name) {
            $prefix = $this->install($name);
            $quote = $name === 'mysql' ? '`' : '"';
            $targets[$name] = [
                fn (): QueueDriverInterface => new PdoQueueDriver($this->pdo($name), $prefix),
                function (string $id, string $payload) use ($name, $prefix, $quote): void {
                    $statement = $this->pdo($name)->prepare('UPDATE ' . $quote . $prefix . 'messages' . $quote . ' SET payload = :payload WHERE message_id = :id');
                    $statement->execute(['payload' => $payload, 'id' => $id]);
                },
            ];
        }
        $namespace = 'audit-' . bin2hex(random_bytes(6));
        $targets['redis'] = [
            fn (): QueueDriverInterface => new RedisQueueDriver($this->redis(), $namespace, []),
            function (string $id, string $payload) use ($namespace): void {
                $redis = $this->redis();
                foreach (['audit', 'dead', 'fidelity', 'idem', 'poison'] as $queue) {
                    self::redisCall($redis, 'eval', "if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]) end return 1",
                        ['gouveatech:queues:{' . $namespace . ':' . $queue . '}:messages', $id, $payload], 1);
                }
            },
        ];

        return $targets;
    }

    private function install(string $name): string
    {
        $prefix = 'gtq_' . substr(bin2hex(random_bytes(4)), 0, 8) . '_';
        PdoQueueSchema::install($this->pdo($name), $prefix);
        $this->tables[] = [$name, $prefix . 'messages'];

        return $prefix;
    }

    private function pdo(string $name): PDO
    {
        return new PDO($this->dsn($name), $this->user($name), $this->password($name), [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
    }

    private function dsn(string $name): string
    {
        $dsn = getenv('QUEUES_TEST_' . strtoupper($name) . '_DSN');
        if (!is_string($dsn) || $dsn === '') {
            throw new RuntimeException('Missing real service DSN for ' . $name . '.');
        }

        return $dsn;
    }

    private function user(string $name): ?string
    {
        $value = getenv('QUEUES_TEST_' . strtoupper($name) . '_USER');

        return is_string($value) && $value !== '' ? $value : null;
    }

    private function password(string $name): ?string
    {
        $value = getenv('QUEUES_TEST_' . strtoupper($name) . '_PASSWORD');

        return is_string($value) && $value !== '' ? $value : null;
    }

    /** @return array<string, string> */
    private function pdoEnvironment(string $name, string $prefix): array
    {
        return ['GTQ_DRIVER' => 'pdo', 'GTQ_PDO_DSN' => $this->dsn($name), 'GTQ_PDO_USER' => (string) $this->user($name),
            'GTQ_PDO_PASSWORD' => (string) $this->password($name), 'GTQ_PDO_PREFIX' => $prefix];
    }

    /** @return array<string, string> */
    private function redisEnvironment(string $namespace): array
    {
        return ['GTQ_DRIVER' => 'redis', 'GTQ_REDIS_HOST' => (string) getenv('QUEUES_TEST_REDIS_HOST'),
            'GTQ_REDIS_PORT' => (string) getenv('QUEUES_TEST_REDIS_PORT'),
            'GTQ_REDIS_PASSWORD' => (string) (getenv('QUEUES_TEST_REDIS_PASSWORD') ?: ''), 'GTQ_REDIS_NAMESPACE' => $namespace];
    }

    private function redis(): object
    {
        if (!class_exists('Redis')) {
            throw new RuntimeException('The integration job must install ext-redis.');
        }
        $redis = (new ReflectionClass('Redis'))->newInstance();
        self::redisCall($redis, 'connect', (string) getenv('QUEUES_TEST_REDIS_HOST'), (int) getenv('QUEUES_TEST_REDIS_PORT'), 3.0);
        $password = getenv('QUEUES_TEST_REDIS_PASSWORD');
        if (is_string($password) && $password !== '') {
            self::redisCall($redis, 'auth', $password);
        }

        return $redis;
    }

    private static function redisCall(object $redis, string $method, mixed ...$arguments): mixed
    {
        $callable = [$redis, $method];
        if (!is_callable($callable)) {
            throw new RuntimeException('Redis client lacks ' . $method . '().');
        }

        return $callable(...$arguments);
    }
}
