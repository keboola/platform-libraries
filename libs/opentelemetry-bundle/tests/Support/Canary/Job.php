<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use Closure;
use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;

/**
 * Methods of an application that are traced with #[WithSpan] and with Spans::traceMethod().
 */
class Job
{
    #[WithSpan('job report')]
    public function report(
        #[SpanAttribute('my-app.callback')]
        string $callbackUrl,
        #[SpanAttribute('db.query.text')]
        string $statement,
        #[SpanAttribute('my-app.token')]
        string $token,
        #[SpanAttribute('my-app.note')]
        string $note,
    ): void {
    }

    /**
     * Traced by Spans::traceMethod(), which takes its name and attributes from the arguments.
     *
     * @param array<non-empty-string, string> $attributes
     */
    public function step(string $name, array $attributes): void
    {
    }

    /**
     * @param Closure(): void $work
     */
    #[WithSpan('job call')]
    public function call(Closure $work): void
    {
        $work();
    }
}
