<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;
use OpenTelemetry\API\Trace\SpanKind;

/**
 * One piece of work of a unit, marked with #[WithSpan] and traced with Spans::traceMethod().
 */
class Step
{
    #[WithSpan('marked step', SpanKind::KIND_PRODUCER)]
    public function marked(#[SpanAttribute('my-app.unit')] string $unit): void
    {
        $this->traced($unit);
    }

    public function traced(string $unit): void
    {
    }
}
