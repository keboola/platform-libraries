<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use Closure;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Instrumentation\CachedInstrumentation;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\SDK\Trace\TracerProviderInterface;
use Throwable;

/**
 * The hooks of one method of Spans::traceMethod(). An error in tracing never reaches the method.
 *
 * @internal
 */
class TracedMethod
{
    use LogsMessagesTrait;

    private const INSTRUMENTATION_NAME = 'keboola.opentelemetry_bundle.trace_method';

    private readonly CachedInstrumentation $instrumentation;
    private readonly CallSpans $calls;
    private bool $warned = false;

    /**
     * @param Closure(mixed, array<mixed>): (array{
     *     name: non-empty-string,
     *     kind?: SpanKind::KIND_*,
     *     attributes?: array<non-empty-string, mixed>,
     * }|null) $onStart
     * @param (Closure(SpanInterface, mixed, array<mixed>, mixed, Throwable|null): void)|null $onEnd
     * @param (Closure(Throwable): bool)|null $isError
     */
    public function __construct(
        private readonly string $method,
        private readonly Closure $onStart,
        private readonly ?Closure $onEnd,
        private readonly bool $flushOnEnd,
        private readonly ?Closure $isError,
    ) {
        $this->instrumentation = new CachedInstrumentation(self::INSTRUMENTATION_NAME);
        $this->calls = new CallSpans();
    }

    /**
     * @param array<mixed> $params
     */
    public function pre(mixed $object, array $params): void
    {
        $call = null;
        try {
            $description = ($this->onStart)($object, $params);
            if ($description !== null) {
                $call = CallSpan::start($this->instrumentation->tracer()
                    ->spanBuilder($description['name'])
                    ->setSpanKind($description['kind'] ?? SpanKind::KIND_INTERNAL)
                    ->setAttributes($description['attributes'] ?? []));
            }
        } catch (Throwable $e) {
            $this->warn($e);
        } finally {
            $this->calls->push($call);
        }
    }

    // The extension replaces the result of the method with any return type but void. It refuses a typed
    // $returnValue for a method that returns by reference, and a destroyed fiber passes as $exception an object that
    // is no Throwable.
    /**
     * @param array<mixed> $params
     * @param mixed $returnValue
     * @param mixed $exception
     */
    public function post(mixed $object, array $params, $returnValue, $exception): void
    {
        $exception = $exception instanceof Throwable ? $exception : null;
        $call = $this->calls->pop();
        if ($call === null) {
            return;
        }

        $call->detach();
        if ($this->onEnd !== null) {
            try {
                ($this->onEnd)($call->span, $object, $params, $returnValue, $exception);
            } catch (Throwable $e) {
                $this->warn($e);
            }
        }
        $call->end($exception, $exception !== null && $this->isError($exception));

        if ($this->flushOnEnd) {
            $this->flush();
        }
    }

    private function isError(Throwable $exception): bool
    {
        try {
            return $this->isError === null || ($this->isError)($exception);
        } catch (Throwable $e) {
            $this->warn($e);

            return true;
        }
    }

    private function flush(): void
    {
        try {
            $tracerProvider = Globals::tracerProvider();
            if ($tracerProvider instanceof TracerProviderInterface) {
                $tracerProvider->forceFlush();
            }
        } catch (Throwable $e) {
            $this->warn($e);
        }
    }

    // once: the method may run in a loop. Only the class: a message can hold anything.
    private function warn(Throwable $e): void
    {
        if ($this->warned) {
            return;
        }
        $this->warned = true;
        self::logWarning(sprintf('Tracing of %s failed with %s', $this->method, $e::class));
    }
}
