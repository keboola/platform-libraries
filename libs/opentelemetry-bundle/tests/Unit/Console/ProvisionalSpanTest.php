<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use Keboola\OpenTelemetryBundle\Console\ProvisionalSpan;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\Sampler\AlwaysOffSampler;
use OpenTelemetry\SDK\Trace\Sampler\AlwaysOnSampler;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\TestCase;

class ProvisionalSpanTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        DroppedTraces::reset();
    }

    protected function tearDown(): void
    {
        DroppedTraces::reset();

        parent::tearDown();
    }

    public function testDropsTheTraceOfARecordedSpan(): void
    {
        $span = (new TracerProvider(null, new AlwaysOnSampler()))->getTracer('test')->spanBuilder('console')->startSpan();

        (new ProvisionalSpan($span, Context::storage()->attach(Context::getCurrent()), Context::getCurrent()))->drop();

        self::assertTrue(DroppedTraces::has($span->getContext()->getTraceId()));
        Context::storage()->scope()?->detach();
    }

    public function testRegistersNoTraceThatNothingExports(): void
    {
        $span = (new TracerProvider(null, new AlwaysOffSampler()))->getTracer('test')->spanBuilder('console')->startSpan();

        (new ProvisionalSpan($span, Context::storage()->attach(Context::getCurrent()), Context::getCurrent()))->drop();

        self::assertFalse(DroppedTraces::has($span->getContext()->getTraceId()));
        Context::storage()->scope()?->detach();
    }
}
