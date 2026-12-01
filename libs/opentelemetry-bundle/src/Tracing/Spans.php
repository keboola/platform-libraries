<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use Closure;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\SpanKind;
use Throwable;

use function OpenTelemetry\Instrumentation\hook;

/**
 * Spans for the methods of an application (record 0011).
 */
class Spans
{
    /** @var array<string, true> */
    private static array $traced = [];

    /**
     * Wraps every call of the method in a span, which is a child of the current span.
     *
     * The method may be private, and the class may be an interface or a parent class: implementations and
     * subclasses are covered. Register while the application starts: a registration after the first call of the
     * method has no effect. Only the first registration for a class and method counts.
     *
     * @param class-string $class
     * @param Closure(mixed, array<mixed>): (array{
     *     name: non-empty-string,
     *     kind?: SpanKind::KIND_*,
     *     attributes?: array<non-empty-string, mixed>,
     * }|null) $onStart receives the object (the class name for a static call) and the arguments of the call; null
     *     means no span for this call. Name the span after a value only once the code knows the value.
     * @param (Closure(SpanInterface, mixed, array<mixed>, mixed, Throwable|null): void)|null $onEnd receives the
     *     span, the object, the arguments, the returned value and the thrown exception
     * @param bool $flushOnEnd export when the span has ended, for a unit of work of a loop
     * @param (Closure(Throwable): bool)|null $isError whether the exception makes the span an error; by default
     *     every one does. The span records the exception either way.
     */
    public static function traceMethod(
        string $class,
        string $method,
        Closure $onStart,
        ?Closure $onEnd = null,
        bool $flushOnEnd = false,
        ?Closure $isError = null,
    ): void {
        $name = ltrim($class, '\\') . '::' . $method;
        // a second hook would make a second span, as when a kernel boots again in the same process
        if (isset(self::$traced[strtolower($name)])) {
            return;
        }
        self::$traced[strtolower($name)] = true;

        $tracedMethod = new TracedMethod($name, $onStart, $onEnd, $flushOnEnd, $isError);
        hook($class, $method, pre: $tracedMethod->pre(...), post: $tracedMethod->post(...));
    }
}
