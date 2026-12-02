<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use OpenTelemetry\API\Trace\TracerInterface;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use OpenTelemetry\Context\Propagation\TextMapPropagatorInterface;

class ServiceConsumer
{
    public function __construct(
        public readonly TracerProviderInterface $tracerProvider,
        public readonly TextMapPropagatorInterface $propagator,
        public readonly TracerInterface $tracer,
    ) {
    }
}
