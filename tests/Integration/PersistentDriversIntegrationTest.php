<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Integration;

use DateTimeImmutable;
use GouveaTech\Queues\Driver\PdoQueueDriver;
use GouveaTech\Queues\Driver\PdoQueueSchema;
use GouveaTech\Queues\Driver\RedisQueueDriver;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\LeaseOwnershipException;
use GouveaTech\Queues\Message;
use PDO;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use RuntimeException;

final class PersistentDriversIntegrationTest extends TestCase
{
    public function testRealMysqlAndPostgresqlDriversCoverLifecycleAndAtomicLeases(): void
    {
        foreach (['mysql', 'pgsql'] as $name) {
            $this->assertDriverLifecycle($this->pdoDriver($this->pdo($name)), $name);
        }
    }

    public function testRedisDriverCoversLifecycleAndAtomicLeases(): void
    {
        $redis = $this->redis();
        $driver = new RedisQueueDriver($redis, 'test-' . bin2hex(random_bytes(6)), ['integration']);
        $this->assertDriverLifecycle($driver, 'redis');
        if (method_exists($redis, 'close')) {
            call_user_func([$redis, 'close']);
        }
    }

    public function testConcurrentProcessesReserveDistinctPdoMessages(): void
    {
        foreach (['mysql', 'pgsql'] as $name) {
            $prefix = $this->newPrefix();
            $driver = $this->pdoDriver($this->pdo($name), $prefix);
            $this->assertConcurrentReservations($driver, $name, $this->connectionEnvironment($name, $prefix));
        }
    }

    public function testConcurrentProcessesReserveDistinctRedisMessages(): void
    {
        $redis = $this->redis();
        $namespace = 'concurrency-' . bin2hex(random_bytes(6));
        $driver = new RedisQueueDriver($redis, $namespace, ['integration']);
        $environment = [
            'GTQ_CONCURRENCY_DRIVER' => 'redis',
            'GTQ_CONCURRENCY_HOST' => (string) getenv('QUEUES_TEST_REDIS_HOST'),
            'GTQ_CONCURRENCY_PORT' => (string) getenv('QUEUES_TEST_REDIS_PORT'),
            'GTQ_CONCURRENCY_PASSWORD' => (string) (getenv('QUEUES_TEST_REDIS_PASSWORD') ?: ''),
            'GTQ_CONCURRENCY_NAMESPACE' => $namespace,
        ];
        $this->assertConcurrentReservations($driver, 'redis', $environment);
        if (method_exists($redis, 'close')) {
            call_user_func([$redis, 'close']);
        }
    }

    private function assertDriverLifecycle(PdoQueueDriver|RedisQueueDriver $driver, string $name): void
    {
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $queue = 'integration';
        $low = new Message('integration.job', ['n' => 1], $queue, 1, null, [], null, $name . '-dedupe');
        $duplicate = new Message('integration.job', ['n' => 2], $queue, 9, null, [], null, $name . '-dedupe');
        $high = new Message('integration.job', ['n' => 3], $queue, 9);
        $later = new Message('integration.job', ['n' => 4], $queue, 9, $now->modify('+10 seconds'));
        self::assertFalse($driver->enqueue(Envelope::initial($low, $now))->duplicate);
        self::assertTrue($driver->enqueue(Envelope::initial($duplicate, $now))->duplicate);
        $driver->enqueue(Envelope::initial($high, $now));
        $driver->enqueue(Envelope::initial($later, $now));
        $lease = $driver->reserve($queue, str_repeat('a', 48), $now, $now->modify('+1 second'));
        self::assertSame($high->id, $lease?->envelope->message->id, $name . ' priority ordering');
        $wrong = new \GouveaTech\Queues\Lease($lease->envelope, str_repeat('b', 48), $lease->expiresAt);
        try {
            $driver->acknowledge($wrong, $now);
            self::fail($name . ' accepted the wrong lease owner.');
        } catch (LeaseOwnershipException) {
            $driver->acknowledge($lease, $now);
        }
        $lowLease = $driver->reserve($queue, str_repeat('c', 48), $now, $now->modify('+1 second'));
        self::assertSame($low->id, $lowLease?->envelope->message->id);
        $driver->acknowledge($lowLease, $now);
        self::assertNull($driver->reserve($queue, str_repeat('d', 48), $now, $now->modify('+1 second')));
        $expired = new Message('integration.job', [], $queue);
        $driver->enqueue(Envelope::initial($expired, $now));
        $expiredLease = $driver->reserve($queue, str_repeat('e', 48), $now, $now->modify('+1 second'));
        self::assertNotNull($expiredLease);
        self::assertSame(1, $driver->recoverExpired($now->modify('+1 second'), 1));
        self::assertSame($expired->id, $driver->listFailed($queue)[0]->envelope->message->id);
        self::assertTrue($driver->retryFailed($expired->id, $now, $queue));
        self::assertSame(1, $driver->reserve($queue, str_repeat('f', 48), $now, $now->modify('+1 minute'))?->envelope->attempt);
    }

    /** @param array<string, string> $extraEnvironment */
    private function assertConcurrentReservations(PdoQueueDriver|RedisQueueDriver $driver, string $name, array $extraEnvironment): void
    {
        $queue = $driver instanceof RedisQueueDriver ? 'integration' : 'concurrent';
        if ($driver instanceof RedisQueueDriver) {
            $driver->registerQueue($queue);
        }
        $now = new DateTimeImmutable('2026-12-23T12:00:00Z');
        $first = new Message('integration.job', ['n' => 1], $queue);
        $second = new Message('integration.job', ['n' => 2], $queue);
        $driver->enqueue(Envelope::initial($first, $now));
        $driver->enqueue(Envelope::initial($second, $now));
        $gate = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'gtq-gate-' . bin2hex(random_bytes(8));
        $worker = __DIR__ . DIRECTORY_SEPARATOR . 'reserve_worker.php';
        $environment = array_merge($this->baseProcessEnvironment(), $extraEnvironment,
            ['GTQ_CONCURRENCY_GATE' => $gate, 'GTQ_CONCURRENCY_QUEUE' => $queue]);
        $pipes = [];
        $processes = [];
        for ($index = 0; $index < 2; $index++) {
            $command = escapeshellarg(PHP_BINARY) . ' ' . escapeshellarg($worker);
            $process = proc_open($command, [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $childPipes, dirname(__DIR__, 2), $environment);
            if (!is_resource($process)) {
                self::fail('Could not start a real concurrent reservation worker for ' . $name . '.');
            }
            fclose($childPipes[0]);
            $processes[] = $process;
            $pipes[] = [$childPipes[1], $childPipes[2]];
        }
        file_put_contents($gate, 'go');
        $outputs = [];
        foreach ($processes as $index => $process) {
            $outputs[] = trim((string) stream_get_contents($pipes[$index][0]));
            $errors = trim((string) stream_get_contents($pipes[$index][1]));
            fclose($pipes[$index][0]);
            fclose($pipes[$index][1]);
            $exitCode = proc_close($process);
            self::assertSame(0, $exitCode, $name . ' worker failed: ' . $errors);
        }
        @unlink($gate);
        self::assertCount(2, array_unique($outputs), $name . ' workers must reserve distinct message IDs.');
        self::assertNotContains('', $outputs, $name . ' worker unexpectedly found no message.');
    }

    private function pdo(string $name): PDO
    {
        $dsn = getenv('QUEUES_TEST_' . strtoupper($name) . '_DSN');
        if (!is_string($dsn) || $dsn === '') {
            throw new RuntimeException('Missing real service DSN for ' . $name . '.');
        }
        $user = getenv('QUEUES_TEST_' . strtoupper($name) . '_USER');
        $password = getenv('QUEUES_TEST_' . strtoupper($name) . '_PASSWORD');
        return new PDO($dsn, is_string($user) ? $user : null, is_string($password) ? $password : null,
            [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION, PDO::ATTR_EMULATE_PREPARES => false]);
    }

    private function pdoDriver(PDO $pdo, ?string $prefix = null): PdoQueueDriver
    {
        $tablePrefix = $prefix ?? $this->newPrefix();
        PdoQueueSchema::install($pdo, $tablePrefix);
        return new PdoQueueDriver($pdo, $tablePrefix);
    }

    private function newPrefix(): string
    {
        return 'gtq_' . substr(bin2hex(random_bytes(6)), 0, 8) . '_';
    }

    /** @return array<string, string> */
    private function connectionEnvironment(string $name, string $prefix): array
    {
        $base = 'QUEUES_TEST_' . strtoupper($name) . '_';
        return ['GTQ_CONCURRENCY_DRIVER' => 'pdo', 'GTQ_CONCURRENCY_DSN' => (string) getenv($base . 'DSN'),
            'GTQ_CONCURRENCY_USER' => (string) (getenv($base . 'USER') ?: ''),
            'GTQ_CONCURRENCY_PASSWORD' => (string) (getenv($base . 'PASSWORD') ?: ''), 'GTQ_CONCURRENCY_PREFIX' => $prefix];
    }

    /** @return object */
    private function redis(): object
    {
        $class = 'Redis';
        if (!class_exists($class)) {
            throw new RuntimeException('The integration job must install ext-redis.');
        }
        $redis = (new ReflectionClass($class))->newInstance();
        call_user_func([$redis, 'connect'], (string) getenv('QUEUES_TEST_REDIS_HOST'), (int) getenv('QUEUES_TEST_REDIS_PORT'), 3.0);
        $password = getenv('QUEUES_TEST_REDIS_PASSWORD');
        if (is_string($password) && $password !== '') {
            call_user_func([$redis, 'auth'], $password);
        }
        return $redis;
    }

    /** @return array<string, string> */
    private function baseProcessEnvironment(): array
    {
        $environment = [];
        foreach (['PATH', 'Path', 'SystemRoot', 'WINDIR', 'TEMP', 'TMP'] as $key) {
            $value = getenv($key);
            if (is_string($value)) {
                $environment[$key] = $value;
            }
        }
        return $environment;
    }
}
