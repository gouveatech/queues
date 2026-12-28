<?php

declare(strict_types=1);

use GouveaTech\Core\Config\ConfigRepository;
use GouveaTech\Core\Container\Container;
use GouveaTech\Queues\Contract\JobHandlerInterface;
use GouveaTech\Queues\Contract\QueueInterface;
use GouveaTech\Queues\Driver\SyncQueueDriver;
use GouveaTech\Queues\JobContext;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\Provider\QueuesServiceProvider;

$autoload = dirname(__DIR__) . '/vendor/autoload.php';
if (!is_file($autoload)) {
    $autoload = dirname(__DIR__, 3) . '/autoload.php';
}
require $autoload;

final class WelcomeHandler implements JobHandlerInterface
{
    public function handle(JobContext $context, array $payload): void
    {
        $recipient = $payload['recipient'] ?? null;
        fwrite(STDOUT, 'Handled message ' . $context->messageId() . ' for ' . (is_string($recipient) ? $recipient : 'unknown') . PHP_EOL);
    }
}

$container = new Container();
$container->instance(WelcomeHandler::class, new WelcomeHandler());
$provider = new QueuesServiceProvider(new SyncQueueDriver(), ['welcome.send' => WelcomeHandler::class]);
$provider->register($container, new ConfigRepository());
$queue = $container->get(QueueInterface::class);
if (!$queue instanceof QueueInterface) {
    throw new RuntimeException('Queue service was not registered.');
}
$receipt = $queue->dispatch(new Message('welcome.send', ['recipient' => 'demo@example.test']));
fwrite(STDOUT, 'Completed inline: ' . (($receipt->inlineResult?->status->value) ?? 'no') . PHP_EOL);
