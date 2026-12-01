<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use Closure;
use Fiber;
use OpenTelemetry\API\Globals;
use OpenTelemetry\Context\Context;
use Throwable;

/**
 * Plain methods for Spans::traceMethod(). A hook stays for the life of the process, so each test has its own method.
 */
class Dispatcher
{
    public function named(string $event): string
    {
        return 'handled ' . $event;
    }

    public function withKind(): void
    {
    }

    public function recurse(int $depth): void
    {
        if ($depth > 0) {
            $this->recurse($depth - 1);
        }
    }

    public function fails(Throwable $error): void
    {
        throw $error;
    }

    public function failsAsExpected(Throwable $error): void
    {
        throw $error;
    }

    public function failsWithBrokenCheck(Throwable $error): void
    {
        throw $error;
    }

    public function observed(string $value): string
    {
        return strrev($value);
    }

    public function observedAndFails(Throwable $error): void
    {
        throw $error;
    }

    public function brokenOnEnd(): int
    {
        return 1;
    }

    public function brokenOnStart(Closure $inner): string
    {
        $inner();

        return 'done';
    }

    public function aroundBrokenOnStart(Closure $inner): void
    {
        $inner();
    }

    public function leaks(): void
    {
        $span = Globals::tracerProvider()->getTracer('test')->spanBuilder('leaked')->startSpan();
        Context::storage()->attach($span->storeInContext(Context::getCurrent()));
    }

    public function callsPrivate(): int
    {
        return $this->hidden();
    }

    private function hidden(): int
    {
        return 2;
    }

    public static function aStatic(): void
    {
    }

    public function flushed(): void
    {
    }

    public function registeredTwice(): void
    {
    }

    public function suspends(string $name): void
    {
        Fiber::suspend($name);
    }

    /** @var list<string> */
    private array $rows = [];

    /**
     * @return list<string>
     */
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

    /**
     * @return list<string>
     */
    public function &nestedRows(): array
    {
        return $this->rows;
    }

    public function abandoned(): void
    {
        Fiber::suspend();
    }
}
