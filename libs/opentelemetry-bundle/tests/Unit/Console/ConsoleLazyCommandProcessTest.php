<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Tests\Support\Console\MethodCommandSupport;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\TestCase;

/**
 * Symfony runs the command behind a lazy one, so the tracer sees the class or the method that has the attribute. The
 * application runs in a process of its own: the debug kernel of FrameworkBundle loads classes of the lowest versions,
 * which report deprecations of PHP.
 */
class ConsoleLazyCommandProcessTest extends TestCase
{
    public function testALazyCommandWithTheAttributeGetsNoRootWhateverNameItIsRunBy(): void
    {
        $result = $this->runCommands(['app:lazy', 'app:lazy-alias', 'app:plain']);

        self::assertSame(['app:plain'], $result['roots']);
    }

    public function testALazyCommandOfAMethodGetsNoRootWhenItOrItsClassHasTheAttribute(): void
    {
        self::skipWithoutMethodCommands();

        $result = $this->runCommands([
            'app:method-daemon',
            'app:method-alias',
            'app:method-job',
            'app:marked-class-one',
            'app:marked-class-two',
        ]);

        self::assertSame(['app:method-job'], $result['roots']);
    }

    private static function skipWithoutMethodCommands(): void
    {
        if (!MethodCommandSupport::isAvailable()) {
            self::markTestSkipped('Symfony allows #[AsCommand] on a method from 8.1');
        }
    }

    /**
     * @param list<string> $commands
     * @return array{lazy: array<string, bool>, exit: array<string, int>, roots: list<string>}
     */
    private function runCommands(array $commands): array
    {
        $environment = ['TEST_COMMANDS' => implode(',', $commands)];
        $process = PhpProcess::run('lazy-console', $environment, ['display_errors=stderr']);
        /** @var array{lazy: array<string, bool>, exit: array<string, int>, roots: list<string>} $result */
        $result = $process->result();

        // a LazyCommand where the loader holds the name, so the tracer has to look behind it
        self::assertSame(array_fill_keys($commands, true), $result['lazy'], $process->errorOutput);
        self::assertSame(array_fill_keys($commands, 0), $result['exit'], $process->errorOutput);

        return $result;
    }
}
