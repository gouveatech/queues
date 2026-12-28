<?php

declare(strict_types=1);

use GouveaTech\Queues\Driver\PdoQueueDriver;
use GouveaTech\Queues\Driver\PdoQueueSchema;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Message;

$autoload = dirname(__DIR__) . '/vendor/autoload.php';
if (!is_file($autoload)) {
    $autoload = dirname(__DIR__, 3) . '/autoload.php';
}
require $autoload;

$pdo = new PDO('sqlite:' . sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'gouveatech-queues-example.sqlite', options: [
    PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
]);
PdoQueueSchema::install($pdo, 'queues_demo_');
$driver = new PdoQueueDriver($pdo, 'queues_demo_');
$message = new Message('report.generate', ['report' => 'weekly'], 'reports', 3);
$driver->enqueue(Envelope::initial($message, new DateTimeImmutable('now')));
$lease = $driver->reserve('reports', bin2hex(random_bytes(24)), new DateTimeImmutable('now'), new DateTimeImmutable('+1 minute'));
if ($lease !== null) {
    fwrite(STDOUT, 'Reserved ' . $lease->envelope->message->id . '; application handler execution is left to the caller.' . PHP_EOL);
    $driver->acknowledge($lease, new DateTimeImmutable('now'));
}
