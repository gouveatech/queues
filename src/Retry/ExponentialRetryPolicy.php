<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Retry;

use DateInterval;
use DateTimeImmutable;
use Throwable;
use GouveaTech\Queues\Contract\JitterSourceInterface;
use GouveaTech\Queues\Contract\RetryPolicyInterface;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\NonRetryableJobExceptionInterface;
use InvalidArgumentException;

final class ExponentialRetryPolicy implements RetryPolicyInterface
{
    private readonly JitterSourceInterface $jitter;

    public function __construct(
        private readonly int $attemptLimit = 5,
        private readonly int $baseDelaySeconds = 1,
        private readonly int $maximumDelaySeconds = 300,
        private readonly float $jitterRatio = 0.2,
        ?JitterSourceInterface $jitter = null,
    ) {
        if ($attemptLimit < 1 || $attemptLimit > 100 || $baseDelaySeconds < 0 || $baseDelaySeconds > 86_400
            || $maximumDelaySeconds < $baseDelaySeconds || $maximumDelaySeconds > 604_800
            || !is_finite($jitterRatio) || $jitterRatio < 0.0 || $jitterRatio > 0.5) {
            throw new InvalidArgumentException('Retry policy configuration is outside the supported range.');
        }
        $this->jitter = $jitter ?? new RandomJitterSource();
    }

    public function maxAttempts(): int
    {
        return $this->attemptLimit;
    }

    public function retryAt(Envelope $envelope, Throwable $failure, DateTimeImmutable $failedAt): ?DateTimeImmutable
    {
        if ($failure instanceof NonRetryableJobExceptionInterface || $envelope->attempt >= $this->attemptLimit) {
            return null;
        }
        $shift = min(30, max(0, $envelope->attempt - 1));
        $delay = min($this->maximumDelaySeconds, $this->baseDelaySeconds * (2 ** $shift));
        $spread = (int) floor($delay * $this->jitterRatio);
        $delay = max(0, min($this->maximumDelaySeconds, $delay + $this->jitter->offset($spread)));

        return $failedAt->add(new DateInterval('PT' . $delay . 'S'));
    }
}
