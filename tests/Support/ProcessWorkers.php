<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Support;

use RuntimeException;

/** Starts real PHP worker processes (tests/Support/queue_worker.php) against shared storage. */
final class ProcessWorkers
{
    /**
     * Start $count workers in $mode, release them together through a gate file and return their outputs.
     *
     * @param array<string, string> $environment
     * @return list<string>
     */
    public static function run(array $environment, string $mode, int $count): array
    {
        $gate = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'gtq-gate-' . bin2hex(random_bytes(8));
        $started = [];
        for ($index = 0; $index < $count; $index++) {
            $started[] = self::start($environment + ['GTQ_GATE' => $gate], $mode);
        }
        file_put_contents($gate, 'go');
        $outputs = [];
        try {
            foreach ($started as [$process, $pipes]) {
                $output = (string) stream_get_contents($pipes[1]);
                $errors = (string) stream_get_contents($pipes[2]);
                fclose($pipes[1]);
                fclose($pipes[2]);
                $exitCode = proc_close($process);
                if ($exitCode !== 0) {
                    throw new RuntimeException('Queue worker exited with ' . $exitCode . ': ' . trim($errors));
                }
                $outputs[] = $output;
            }
        } finally {
            @unlink($gate);
        }

        return $outputs;
    }

    /**
     * Start one worker, wait until it prints a line starting with $marker, then kill it abruptly
     * (TerminateProcess on Windows, SIGKILL elsewhere) and return that line.
     *
     * @param array<string, string> $environment
     */
    public static function startAndKill(array $environment, string $mode, string $marker): string
    {
        [$process, $pipes] = self::start($environment + ['GTQ_GATE' => ''], $mode);
        $line = null;
        $seen = '';
        while (($read = fgets($pipes[1])) !== false) {
            $seen .= $read;
            if (str_starts_with($read, $marker)) {
                $line = rtrim($read, "\r\n");
                break;
            }
        }
        proc_terminate($process, 9);
        $errors = (string) stream_get_contents($pipes[2]);
        fclose($pipes[1]);
        fclose($pipes[2]);
        proc_close($process);
        if ($line === null) {
            throw new RuntimeException('Queue worker never reached "' . $marker . '": ' . trim($seen . ' ' . $errors));
        }

        return $line;
    }

    /**
     * @param array<string, string> $environment
     * @return array{0: resource, 1: array<int, resource>}
     */
    private static function start(array $environment, string $mode): array
    {
        $command = [PHP_BINARY];
        foreach (self::inheritedIni() as $setting) {
            $command[] = '-d';
            $command[] = $setting;
        }
        $command[] = __DIR__ . DIRECTORY_SEPARATOR . 'queue_worker.php';
        $command[] = $mode;
        $process = proc_open($command, [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes, dirname(__DIR__, 2),
            self::baseEnvironment() + $environment);
        if (!is_resource($process)) {
            throw new RuntimeException('Could not start a real queue worker process.');
        }
        fclose($pipes[0]);

        return [$process, $pipes];
    }

    /** @return list<string> */
    private static function inheritedIni(): array
    {
        $settings = [];
        $directory = ini_get('extension_dir');
        if (is_string($directory) && $directory !== '') {
            $settings[] = 'extension_dir=' . $directory;
        }

        return $settings;
    }

    /** @return array<string, string> */
    private static function baseEnvironment(): array
    {
        $environment = [];
        foreach (['PATH', 'Path', 'SystemRoot', 'WINDIR', 'TEMP', 'TMP', 'PHPRC', 'PHP_INI_SCAN_DIR'] as $key) {
            $value = getenv($key);
            if (is_string($value)) {
                $environment[$key] = $value;
            }
        }

        return $environment;
    }
}
