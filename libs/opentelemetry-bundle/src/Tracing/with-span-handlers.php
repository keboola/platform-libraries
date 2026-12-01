<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use Throwable;

// Functions, not static methods: with PHP 8.4 and opcache off, the extension can fail to call a handler given as
// `Class::method` while the traced function throws or exits. The extension refuses a handler whose signature it does
// not accept: the return type has to be void, and `$result` and `$exception` of the one after the call must have no
// type, as a function that returns by reference passes a reference, and a destroyed fiber an object that is no
// Throwable.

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
 * @param mixed $result
 * @param mixed $exception
 */
function withSpanPost(mixed $target, array $params, $result, $exception): void
{
    WithSpanHandler::post($exception instanceof Throwable ? $exception : null);
}
