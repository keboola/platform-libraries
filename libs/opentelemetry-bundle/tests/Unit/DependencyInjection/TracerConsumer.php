<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use OpenTelemetry\API\Trace\TracerInterface;

class TracerConsumer
{
    public function __construct(
        public readonly TracerInterface $anything,
        public readonly ?TracerInterface $optional = null,
    ) {
    }
}
