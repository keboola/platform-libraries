<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use Keboola\OpenTelemetryBundle\Sdk\ShutdownSpanCloser;
use OpenTelemetry\API\Trace\SpanBuilderInterface;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ScopeInterface;
use Throwable;

/**
 * The span of one call of a hooked function, current while the call runs.
 *
 * @internal
 */
class CallSpan
{
    private function __construct(
        public readonly SpanInterface $span,
        private readonly ScopeInterface $scope,
        private readonly ?string $failureAtStart,
    ) {
    }

    public static function start(SpanBuilderInterface $builder): self
    {
        $parent = Context::getCurrent();
        $span = $builder->setParent($parent)->startSpan();

        // not activate(): while assertions are on, its scopes report any other order of detaching as an error
        return new self(
            $span,
            Context::storage()->attach($span->storeInContext($parent)),
            ShutdownSpanCloser::pendingFailure(),
        );
    }

    /**
     * Detaches the scope of this span, and no other one, also when the call has left a scope above it.
     */
    public function detach(): void
    {
        $this->scope->detach();
    }

    public function end(?Throwable $exception, bool $isError): void
    {
        if ($exception !== null) {
            $this->span->recordException($exception);
            if ($isError) {
                $this->span->setStatus(StatusCode::STATUS_ERROR, $exception->getMessage());
            }
        } else {
            // a fatal error, or the exit() of a signal handler, ends the call without an exception
            $interruption = ShutdownSpanCloser::fatalError()
                ?? ($this->failureAtStart === null ? ShutdownSpanCloser::pendingFailure() : null);
            if ($interruption !== null) {
                $this->span->setStatus(StatusCode::STATUS_ERROR, $interruption);
            }
        }
        $this->span->end();
    }
}
