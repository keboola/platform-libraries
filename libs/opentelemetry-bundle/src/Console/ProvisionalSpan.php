<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\ContextInterface;
use OpenTelemetry\Context\ScopeInterface;
use Symfony\Component\Console\Command\Command;
use Throwable;

/**
 * @internal
 */
final class ProvisionalSpan
{
    /** whether the console tracer made the span the root of a command */
    public bool $isClaimed = false;
    /** whether the span has an error of its own: an exception that the application rendered, before any command */
    public bool $hasError = false;
    public bool $isFinished = false;
    public bool $isDropped = false;
    /** the command that the application is about to run with doRunCommand(), which decides the span of the run */
    public ?Command $nextCommand = null;
    /** the command of the console tracer whose root this span is */
    public ?Command $runningCommand = null;
    /** whether that command is in its run(): a render during it is of an error that the command handled */
    public bool $isCommandRunning = false;
    /** the exception that the console tracer recorded on the span */
    public ?Throwable $recorded = null;
    /** the command of a run that no console tracer took over, whose run() this span follows */
    public ?Command $bareCommand = null;
    /** the context without a span that is on top while that command runs */
    public ?ScopeInterface $quietScope = null;

    public function __construct(
        public readonly SpanInterface $span,
        public readonly ScopeInterface $scope,
        /** the context from before the span: it has no span of the run, and none of what the SDK stores with it */
        public readonly ContextInterface $outerContext,
    ) {
    }

    public function drop(): void
    {
        $this->isDropped = true;
        // a span that is not recorded is exported by nobody: its trace needs no place in the registry
        if ($this->span->isRecording()) {
            DroppedTraces::add($this->span->getContext()->getTraceId());
        }
    }

    /**
     * The context of the units of work of a command that has no trace: they are roots of their own.
     */
    public function quietContext(): ContextInterface
    {
        return Span::getInvalid()->storeInContext($this->outerContext);
    }
}
