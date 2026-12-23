<?php

declare(strict_types=1);

use GouveaTech\Queues\Driver\PdoQueueDriver;
use GouveaTech\Queues\Driver\RedisQueueDriver;

require dirname(__DIR__, 2) . '/vendor/autoload.php';

$gate = (string) getenv('GTQ_CONCURRENCY_GATE');
$deadline = microtime(true) + 15;
while (!is_file($gate) && microtime(true) < $deadline) {
    usleep(1_000);
}
if (!is_file($gate)) {
    fwrite(STDERR, 'Concurrency gate timed out.');
    exit(2);
}
$queue = (string) getenv('GTQ_CONCURRENCY_QUEUE');
$now = new DateTimeImmutable('2026-12-23T12:00:00Z');
if ((string) getenv('GTQ_CONCURRENCY_DRIVER') === 'redis') {
    $redisClass = 'Redis';
    $redis = (new ReflectionClass($redisClass))->newInstance();
    call_user_func([$redis, 'connect'], (string) getenv('GTQ_CONCURRENCY_HOST'), (int) getenv('GTQ_CONCURRENCY_PORT'), 3.0);
    $password = (string) getenv('GTQ_CONCURRENCY_PASSWORD');
    if ($password !== '') {
        call_user_func([$redis, 'auth'], $password);
    }
    $driver = new RedisQueueDriver($redis, (string) getenv('GTQ_CONCURRENCY_NAMESPACE'), [$queue]);
} else {
    $pdo = new PDO((string) getenv('GTQ_CONCURRENCY_DSN'), (string) getenv('GTQ_CONCURRENCY_USER'), (string) getenv('GTQ_CONCURRENCY_PASSWORD'),
        [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION, PDO::ATTR_EMULATE_PREPARES => false]);
    $driver = new PdoQueueDriver($pdo, (string) getenv('GTQ_CONCURRENCY_PREFIX'));
}
$reserveDeadline = microtime(true) + 5;
do {
    $lease = $driver->reserve($queue, bin2hex(random_bytes(24)), $now, $now->modify('+1 minute'));
    if ($lease !== null) {
        break;
    }
    usleep(1_000);
} while (microtime(true) < $reserveDeadline);

echo $lease?->envelope->message->id ?? '';
