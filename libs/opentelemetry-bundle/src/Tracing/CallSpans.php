<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use Fiber;
use WeakMap;

/**
 * Pairs the post hook of a call with its pre hook. Calls end in the reverse order of their starts, within one
 * fiber.
 *
 * @internal
 */
class CallSpans
{
    /** @var list<CallSpan|null> */
    private array $main = [];
    /** @var WeakMap<object, list<CallSpan|null>> */
    private WeakMap $fibers;

    public function __construct()
    {
        $this->fibers = new WeakMap();
    }

    /**
     * Every pre hook must push, null for a call without a span.
     */
    public function push(?CallSpan $call): void
    {
        $fiber = Fiber::getCurrent();
        if ($fiber === null) {
            $this->main[] = $call;

            return;
        }

        $calls = $this->fibers[$fiber] ?? [];
        $calls[] = $call;
        $this->fibers[$fiber] = $calls;
    }

    public function pop(): ?CallSpan
    {
        $fiber = Fiber::getCurrent();
        if ($fiber === null) {
            return array_pop($this->main);
        }

        $calls = $this->fibers[$fiber] ?? [];
        $call = array_pop($calls);
        $this->fibers[$fiber] = $calls;

        return $call;
    }
}
