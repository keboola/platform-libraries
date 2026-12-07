<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use RuntimeException;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Throwable;

/**
 * An application that does work of its own around the one of Symfony Console, as a service does with a run lock.
 */
class ServiceApplication extends Application
{
    public function __construct(
        private readonly bool $isLockHeld = false,
        private readonly bool $isReleaseFailing = false,
    ) {
        parent::__construct();
    }

    public function doRun(InputInterface $input, OutputInterface $output): int
    {
        self::query('lock acquire');
        if ($this->isLockHeld) {
            throw new RuntimeException('lock is held');
        }
        try {
            $exitCode = parent::doRun($input, $output);
        } finally {
            self::query('lock release');
        }
        if ($this->isReleaseFailing) {
            throw new RuntimeException('lock release failed');
        }

        return $exitCode;
    }

    /**
     * @param non-empty-string $name
     */
    public static function query(string $name): void
    {
        Globals::tracerProvider()->getTracer('test.db')
            ->spanBuilder($name)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->startSpan()
            ->end();
    }
}
