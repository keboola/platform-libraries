<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use Closure;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\CompletedFuture;
use OpenTelemetry\SDK\Common\Future\ErrorFuture;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;
use Throwable;

/**
 * Answers each export with the next scripted result and records what it was given.
 */
class ScriptedSpanExporter implements SpanExporterInterface
{
    public int $calls = 0;
    /** @var list<list<SpanDataInterface>> */
    public array $batches = [];
    /** @var list<string> */
    public array $delegated = [];
    public bool $throwInsteadOfFailing = false;
    public ?Closure $duringExport = null;

    /**
     * @param list<bool|Throwable> $results
     */
    public function __construct(private array $results)
    {
    }

    public function export(iterable $batch, ?CancellationInterface $cancellation = null): FutureInterface
    {
        $this->calls++;
        $spans = [];
        foreach ($batch as $span) {
            $spans[] = $span;
        }
        $this->batches[] = $spans;
        if ($this->duringExport !== null) {
            ($this->duringExport)();
        }

        $result = array_shift($this->results) ?? true;
        if ($result instanceof Throwable) {
            if ($this->throwInsteadOfFailing) {
                throw $result;
            }

            return new ErrorFuture($result);
        }

        return new CompletedFuture($result);
    }

    public function shutdown(?CancellationInterface $cancellation = null): bool
    {
        $this->delegated[] = 'shutdown';

        return true;
    }

    public function forceFlush(?CancellationInterface $cancellation = null): bool
    {
        $this->delegated[] = 'forceFlush';

        return true;
    }
}
