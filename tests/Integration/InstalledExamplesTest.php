<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Integration;

use FilesystemIterator;
use PHPUnit\Framework\TestCase;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use RuntimeException;
use SplFileInfo;

final class InstalledExamplesTest extends TestCase
{
    public function testDistributedExamplesLoadTheConsumerAutoloaderWhenInstalled(): void
    {
        $projectRoot = dirname(__DIR__, 2);
        $consumerRoot = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'gouveatech-queues-example-consumer-' . bin2hex(random_bytes(8));
        $packageExamples = $consumerRoot . DIRECTORY_SEPARATOR . 'vendor' . DIRECTORY_SEPARATOR . 'gouveatech' . DIRECTORY_SEPARATOR . 'queues' . DIRECTORY_SEPARATOR . 'examples';

        if (!mkdir($packageExamples, 0700, true)) {
            throw new RuntimeException('Unable to create the isolated installed-package fixture.');
        }

        try {
            $consumerAutoloader = $consumerRoot . DIRECTORY_SEPARATOR . 'vendor' . DIRECTORY_SEPARATOR . 'autoload.php';
            $autoloadStub = "<?php\nrequire " . var_export($projectRoot . DIRECTORY_SEPARATOR . 'vendor' . DIRECTORY_SEPARATOR . 'autoload.php', true) . ";\n";
            if (file_put_contents($consumerAutoloader, $autoloadStub) === false) {
                throw new RuntimeException('Unable to create the isolated consumer autoloader.');
            }

            foreach (['basic.php', 'pdo.php'] as $example) {
                $installedExample = $packageExamples . DIRECTORY_SEPARATOR . $example;
                if (!copy($projectRoot . DIRECTORY_SEPARATOR . 'examples' . DIRECTORY_SEPARATOR . $example, $installedExample)) {
                    throw new RuntimeException('Unable to copy the example into the installed-package fixture.');
                }

                $output = $this->runExample($installedExample, $consumerRoot);
                self::assertStringContainsString($example === 'basic.php' ? 'Completed inline:' : 'Reserved ', $output);
            }
        } finally {
            $this->removeDirectory($consumerRoot);
        }
    }

    private function runExample(string $example, string $workingDirectory): string
    {
        $command = [PHP_BINARY, $example];
        $environment = getenv();
        $environment['TMP'] = $workingDirectory;
        $environment['TEMP'] = $workingDirectory;
        $environment['TMPDIR'] = $workingDirectory;
        $process = proc_open($command, [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes, $workingDirectory, $environment);
        if (!is_resource($process)) {
            throw new RuntimeException('Unable to launch an installed example process.');
        }

        fclose($pipes[0]);
        $stdout = stream_get_contents($pipes[1]);
        $stderr = stream_get_contents($pipes[2]);
        fclose($pipes[1]);
        fclose($pipes[2]);
        $exitCode = proc_close($process);
        self::assertSame(0, $exitCode, trim((string) $stdout . "\n" . (string) $stderr));

        return (string) $stdout . (string) $stderr;
    }

    private function removeDirectory(string $path): void
    {
        if (!is_dir($path)) {
            return;
        }

        $items = new RecursiveIteratorIterator(
            new RecursiveDirectoryIterator($path, FilesystemIterator::SKIP_DOTS),
            RecursiveIteratorIterator::CHILD_FIRST,
        );
        foreach ($items as $item) {
            if (!$item instanceof SplFileInfo) {
                throw new RuntimeException('The isolated example fixture contains an unexpected filesystem entry.');
            }

            if ($item->isDir()) {
                rmdir($item->getPathname());
            } else {
                unlink($item->getPathname());
            }
        }

        rmdir($path);
    }
}
