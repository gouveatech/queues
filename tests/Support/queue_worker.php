<?php

declare(strict_types=1);

// Real worker process for the concurrency and crash tests. Modes:
//   drain  wait for the gate, then reserve and acknowledge until the queue is empty, printing each ID
//   hold   reserve one message with a 1-second lease, print "held:<id>" and wait to be killed
//   stall  (PDO only) stop inside the reservation transaction, after the row is locked, print "stalled" and wait

use GouveaTech\Queues\Driver\PdoQueueDriver;
use GouveaTech\Queues\Driver\RedisQueueDriver;
use GouveaTech\Queues\Tests\Support\HookPdo;

require dirname(__DIR__, 2) . '/vendor/autoload.php';

$mode = $argv[1] ?? '';
$queue = (string) getenv('GTQ_QUEUE');
$at = new DateTimeImmutable('2026-12-23T12:00:00.000Z');

$hook = null;
if ($mode === 'stall') {
    $hook = static function (): void {
        echo "stalled\n";
        flush();
        sleep(120);
    };
}
$kind = (string) getenv('GTQ_DRIVER');
if ($kind === 'redis') {
    $redis = (new ReflectionClass('Redis'))->newInstance();
    call_user_func([$redis, 'connect'], (string) getenv('GTQ_REDIS_HOST'), (int) getenv('GTQ_REDIS_PORT'), 3.0);
    $password = (string) getenv('GTQ_REDIS_PASSWORD');
    if ($password !== '') {
        call_user_func([$redis, 'auth'], $password);
    }
    $driver = new RedisQueueDriver($redis, (string) getenv('GTQ_REDIS_NAMESPACE'), [$queue]);
} else {
    $user = getenv('GTQ_PDO_USER');
    $password = getenv('GTQ_PDO_PASSWORD');
    $pdo = new HookPdo((string) getenv('GTQ_PDO_DSN'), is_string($user) && $user !== '' ? $user : null,
        is_string($password) && $password !== '' ? $password : null, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
    $pdo->beforeReserveUpdate = $hook;
    $driver = new PdoQueueDriver($pdo, (string) getenv('GTQ_PDO_PREFIX'));
}

$gate = (string) getenv('GTQ_GATE');
if ($gate !== '') {
    $deadline = microtime(true) + 30;
    while (!is_file($gate) && microtime(true) < $deadline) {
        usleep(1_000);
    }
    if (!is_file($gate)) {
        fwrite(STDERR, 'Concurrency gate timed out.');
        exit(2);
    }
}

if ($mode === 'drain') {
    while (($lease = $driver->reserve($queue, bin2hex(random_bytes(24)), $at, $at->modify('+10 minutes'))) !== null) {
        $driver->acknowledge($lease, $at);
        echo $lease->envelope->message->id, "\n";
    }
    exit(0);
}
if ($mode === 'hold' || $mode === 'stall') {
    $lease = $driver->reserve($queue, bin2hex(random_bytes(24)), $at, $at->modify('+1 second'));
    echo 'held:', $lease?->envelope->message->id ?? '', "\n";
    flush();
    sleep(120);
    exit(0);
}
fwrite(STDERR, 'Unknown worker mode.');
exit(2);
