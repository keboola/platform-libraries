<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use Keboola\OpenTelemetryBundle\Console\ProvisionalSpan;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\Sampler\AlwaysOffSampler;
use OpenTelemetry\SDK\Trace\Sampler\AlwaysOnSampler;
use OpenTelemetry\SDK\Trace\SamplerInterface;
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
        $span = $this->span(new AlwaysOnSampler());

        (new ProvisionalSpan($span, Context::storage()->attach(Context::getCurrent()), Context::getCurrent()))->drop();

        self::assertTrue(DroppedTraces::has($span->getContext()->getTraceId()));
        Context::storage()->scope()?->detach();
    }

    public function testRegistersNoTraceThatNothingExports(): void
    {
        $span = $this->span(new AlwaysOffSampler());

        (new ProvisionalSpan($span, Context::storage()->attach(Context::getCurrent()), Context::getCurrent()))->drop();

        self::assertFalse(DroppedTraces::has($span->getContext()->getTraceId()));
        Context::storage()->scope()?->detach();
    }

    private function span(SamplerInterface $sampler): SpanInterface
    {
        return (new TracerProvider([], $sampler))->getTracer('test')->spanBuilder('console')->startSpan();
    }
}
