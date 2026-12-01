<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use Throwable;

// Functions, not static methods: with PHP 8.4 the extension cannot call a handler given as `Class::method` while the
// traced function throws or exits. The signatures and the void return types are those that the extension expects.

/**
 * @param array<mixed> $params
 * @param array<mixed>|null $spanArguments
 * @param array<mixed>|null $attributes
 */
function withSpanPre(
    mixed $target,
    array $params,
    ?string $class,
    string $function,
    ?string $filename,
    ?int $lineno,
    ?array $spanArguments = [],
    ?array $attributes = [],
): void {
    WithSpanHandler::pre($params, $class, $function, $filename, $lineno, $spanArguments ?? [], $attributes ?? []);
}

/**
 * @param array<mixed> $params
 */
function withSpanPost(mixed $target, array $params, mixed $result, ?Throwable $exception): void
{
    WithSpanHandler::post($exception);
}
