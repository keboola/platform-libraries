<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

use OpenTelemetry\API\Trace\SpanContext;
use OpenTelemetry\API\Trace\SpanContextInterface;
use OpenTelemetry\API\Trace\TraceState;

/**
 * Removes tokens and the secrets of URLs from the trace state of a span context, which a caller writes. The
 * result is for the export only: the context that a process propagates stays as it came (record 0027).
 *
 * @internal
 */
class TraceStateRedactor
{
    public static function redact(SpanContextInterface $context, RedactionAreas $areas): SpanContextInterface
    {
        $urls = $areas->has(RedactionAreas::URL);
        $tokens = $areas->has(RedactionAreas::TOKEN);
        $traceState = (string) $context->getTraceState();
        if ($traceState === '') {
            return $context;
        }

        $members = [];
        foreach (explode(',', $traceState) as $member) {
            [$key, $value] = explode('=', $member, 2) + [1 => ''];
            // a key cannot hold the placeholder, so a member with a token in its key goes
            if ($tokens && TokenRedactor::redact($key) !== $key) {
                continue;
            }
            $value = $urls ? UrlRedactor::redactInText($value) : $value;
            $members[] = $key . '=' . ($tokens ? TokenRedactor::redact($value) : $value);
        }
        $redacted = implode(',', $members);
        if ($redacted === $traceState) {
            return $context;
        }

        $create = $context->isRemote() ? SpanContext::createFromRemoteParent(...) : SpanContext::create(...);

        // a member that is no longer valid empties the whole state
        return $create(
            $context->getTraceId(),
            $context->getSpanId(),
            $context->getTraceFlags(),
            new TraceState($redacted),
        );
    }
}
