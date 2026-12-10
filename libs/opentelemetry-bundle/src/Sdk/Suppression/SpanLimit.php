<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\API\Trace\LocalRootSpan;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\ContextInterface;
use WeakMap;

/**
 * Counts the spans made under each local root span, the root included, and tells when one more is over the
 * limit (record 0049).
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
     * Counts the span that starts in this parent context. A span over the limit is not counted as made: the root
     * gets the number of these as an attribute instead.
     */
    public function isOverLimit(ContextInterface $parentContext): bool
    {
        if (LocalRootSpan::isLocalRoot($parentContext)) {
            return false;
        }
        $root = LocalRootSpan::fromContext($parentContext);
        // a context made without the API of the span holds no root; all of them would share the invalid span
        if (!$root->getContext()->isValid()) {
            return false;
        }
        $made = ($this->made[$root] ?? 1) + 1;
        if ($made <= $this->limit) {
            $this->made[$root] = $made;

            return false;
        }

        $dropped = ($this->dropped[$root] ?? 0) + 1;
        $this->dropped[$root] = $dropped;
        $root->setAttribute(self::DROPPED_ATTRIBUTE, $dropped);

        return true;
    }
}
