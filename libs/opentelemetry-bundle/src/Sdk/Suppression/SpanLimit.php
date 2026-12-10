<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\API\Trace\LocalRootSpan;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\ContextInterface;
use WeakMap;

/**
 * Counts the spans made under each local root span, the root included, and admits a span only while the count is
 * within the limit (record 0049).
 *
 * @internal
 */
final class SpanLimit
{
    public const DROPPED_ATTRIBUTE = 'keboola.spans_dropped';

    /** @var WeakMap<SpanInterface, int> */
    private WeakMap $made;

    /** @var WeakMap<SpanInterface, int> */
    private WeakMap $dropped;

    public function __construct(private readonly int $limit)
    {
        $this->made = new WeakMap();
        $this->dropped = new WeakMap();
    }

    /**
     * Counts the span that starts in this parent context. False when it is over the limit: it is then not counted as
     * made, and the root gets the number of these as an attribute instead.
     */
    public function admit(ContextInterface $parentContext): bool
    {
        $parent = Span::fromContext($parentContext)->getContext();
        if (!$parent->isValid() || $parent->isRemote()) {
            return true;
        }
        $root = LocalRootSpan::fromContext($parentContext);
        // a context made without the API of the span holds no root; all of them would share the invalid span
        if (!$root->getContext()->isValid()) {
            return true;
        }
        $made = ($this->made[$root] ?? 1) + 1;
        if ($made <= $this->limit) {
            $this->made[$root] = $made;

            return true;
        }

        $dropped = ($this->dropped[$root] ?? 0) + 1;
        $this->dropped[$root] = $dropped;
        $root->setAttribute(self::DROPPED_ATTRIBUTE, $dropped);

        return false;
    }
}
