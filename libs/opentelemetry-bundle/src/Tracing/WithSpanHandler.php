<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use OpenTelemetry\API\Instrumentation\CachedInstrumentation;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\SemConv\Attributes\CodeAttributes;
use Throwable;

/**
 * The span of a call of a function marked with #[WithSpan]. The extension reaches it through the functions of
 * `with-span-handlers.php` (record 0011).
 *
 * @internal
 */
class WithSpanHandler
{
    private const INSTRUMENTATION_NAME = 'keboola.opentelemetry_bundle.with_span';

    private static ?CachedInstrumentation $instrumentation = null;
    private static ?CallSpans $calls = null;

    /**
     * @param array<mixed> $params the arguments of the call
     * @param array<mixed> $spanArguments the arguments of #[WithSpan], without its attributes
     * @param array<mixed> $attributes the attributes of #[WithSpan] and of #[SpanAttribute], as the extension
     *     reads them
     */
    public static function pre(
        array $params,
        ?string $class,
        string $function,
        ?string $filename,
        ?int $lineno,
        array $spanArguments,
        array $attributes,
    ): void {
        $call = null;
        try {
            $declaration = FunctionDeclaration::find($class, $function);
            if ($declaration === null) {
                return;
            }

            $qualifiedName = $class === null ? $function : $class . '::' . $function;
            $name = $spanArguments['span_name'] ?? $spanArguments['name'] ?? null;
            /** @var SpanKind::KIND_* $kind */
            $kind = $spanArguments['span_kind'] ?? SpanKind::KIND_INTERNAL;
            /** @var non-empty-string $name */
            $name = is_string($name) && $name !== '' ? $name : $qualifiedName;
            self::$instrumentation ??= new CachedInstrumentation(self::INSTRUMENTATION_NAME);

            $call = CallSpan::start(self::$instrumentation->tracer()
                ->spanBuilder($name)
                ->setSpanKind($kind)
                ->setAttribute(CodeAttributes::CODE_FUNCTION_NAME, $qualifiedName)
                ->setAttribute(CodeAttributes::CODE_FILE_PATH, $filename)
                ->setAttribute(CodeAttributes::CODE_LINE_NUMBER, $lineno)
                ->setAttributes($declaration->attributes($params, $attributes)));
        } catch (Throwable) {
            // no span for this call
        } finally {
            self::calls()->push($call);
        }
    }

    public static function post(?Throwable $exception): void
    {
        $call = self::calls()->pop();
        $call?->detach();
        $call?->end($exception, true);
    }

    private static function calls(): CallSpans
    {
        return self::$calls ??= new CallSpans();
    }
}
