<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Log;

use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use Monolog\LogRecord;
use Monolog\Processor\ProcessorInterface;
use OpenTelemetry\API\Trace\Span;

/**
 * @internal
 */
class TraceContextProcessor implements ProcessorInterface
{
    public const TRACE_ID = 'trace_id';
    public const SPAN_ID = 'span_id';

    public function __invoke(LogRecord $record): LogRecord
    {
        // isValid(), not isRecording(): the ids of an unsampled span still join the logs of several services
        $spanContext = Span::getCurrent()->getContext();
        if ($spanContext->isValid() && !DroppedTraces::has($spanContext->getTraceId())) {
            $record->extra[self::TRACE_ID] = $spanContext->getTraceId();
            $record->extra[self::SPAN_ID] = $spanContext->getSpanId();
        }

        return $record;
    }
}
