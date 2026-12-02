<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Testing;

/**
 * How a PHP process of SeededCanaryTestCase::runPhp() ended.
 */
class PhpRun
{
    public function __construct(
        public readonly int $exitCode,
        public readonly string $output,
        public readonly string $errorOutput,
    ) {
    }
}
