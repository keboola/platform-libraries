<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use Closure;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;
use stdClass;
use Throwable;

class Job
{
    #[WithSpan]
    public function run(Closure $work): mixed
    {
        return $work();
    }

    #[WithSpan('import rows', SpanKind::KIND_PRODUCER, ['my-app.source' => 'file'])]
    public function positional(): void
    {
    }

    #[WithSpan(span_kind: SpanKind::KIND_CLIENT, span_name: 'send rows', attributes: ['my-app.target' => 'queue'])]
    public function named(): void
    {
    }

    /**
     * @param list<string> $tags
     */
    #[WithSpan(attributes: ['my-app.source' => 'file'])]
    public function parameters(
        #[SpanAttribute('my-app.job_id')]
        string $jobId,
        #[SpanAttribute]
        int $rows,
        string $secret,
        #[SpanAttribute(name: 'my-app.tags')]
        array $tags = [],
        #[SpanAttribute]
        ?stdClass $object = null,
        #[SpanAttribute]
        bool $omitted = true,
    ): void {
    }

    #[WithSpan]
    public function fails(Throwable $error): void
    {
        throw $error;
    }

    #[WithSpan]
    public function leaks(): void
    {
        $span = Globals::tracerProvider()->getTracer('test')->spanBuilder('leaked')->startSpan();
        Context::storage()->attach($span->storeInContext(Context::getCurrent()));
    }

    /** @var list<string> */
    private array $rows = [];

    /**
     * @return list<string>
     */
    #[WithSpan('rows by reference')]
    public function &rows(): array
    {
        return $this->rows;
    }

    /**
     * @return list<string>
     */
    public function storedRows(): array
    {
        return $this->rows;
    }

    #[WithSpan('variadic')]
    public function variadic(#[SpanAttribute] string $first = '', string ...$rest): void
    {
    }

    #[WithSpan]
    public static function aStatic(): int
    {
        return 3;
    }
}
