<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use Generator;
use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;

#[WithSpan]
function tracedFunction(#[SpanAttribute('my-app.value')] string $value): string
{
    return $value;
}

#[WithSpan('numbers')]
function tracedGenerator(): Generator
{
    yield 1;
    yield 2;
}
