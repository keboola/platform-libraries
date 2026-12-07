<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\ScopeInterface;
use Symfony\Component\Console\Command\Command;
use Throwable;

/**
 * @internal
 */
class TracedCommand
{
    public ?Throwable $error = null;
    /** whether a signal stopped the command */
    public bool $isStopped = false;

    public function __construct(
        public readonly Command $command,
        /** the span that gets the result of the command */
        public readonly ?SpanInterface $span = null,
        /** whether the tracer started the span, and so records the exception on it and ends it */
        public readonly bool $isRoot = false,
        public readonly ?ScopeInterface $scope = null,
        /** whether the command gets no root: console tracing is off, or a worker of RoadRunner runs it */
        public readonly bool $isUntraced = false,
        /** the run that the span belongs to: it ends at the end of run() and not with the command */
        public readonly ?ProvisionalSpan $run = null,
    ) {
    }
}
