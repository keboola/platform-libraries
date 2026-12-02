<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Sdk\Switches;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\SDK\Common\Configuration\Configuration;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;

/**
 * Drops the successful `PDO::prepare` and `PDOStatement::fetchAll` spans of auto-pdo (record 0023).
 *
 * @internal
 */
class PdoHelperSpanFilterExporter implements SpanExporterInterface
{
    private const SWITCH_VARIABLE = 'KBC_OTEL_PDO_DROP_HELPER_SPANS';
    private const DISTRIBUTE_VARIABLE = 'OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS';
    private const PDO_SCOPE = 'io.opentelemetry.contrib.php.pdo';
    private const HELPER_SPANS = ['PDO::prepare', 'PDOStatement::fetchAll'];

    public function __construct(private readonly SpanExporterInterface $exporter)
    {
    }

    /**
     * @return FutureInterface<bool>
     */
    public function export(iterable $batch, ?CancellationInterface $cancellation = null): FutureInterface
    {
        if ($this->isEnabled()) {
            $kept = [];
            foreach ($batch as $span) {
                if (!$this->isSuccessfulHelperSpan($span)) {
                    $kept[] = $span;
                }
            }
            $batch = $kept;
        }

        return $this->exporter->export($batch, $cancellation);
    }

    public function shutdown(?CancellationInterface $cancellation = null): bool
    {
        return $this->exporter->shutdown($cancellation);
    }

    public function forceFlush(?CancellationInterface $cancellation = null): bool
    {
        return $this->exporter->forceFlush($cancellation);
    }

    private function isEnabled(): bool
    {
        // Without the distributed statement, the dropped prepare span is the only one with the SQL.
        return Switches::isOn(self::SWITCH_VARIABLE, true)
            && Configuration::getBoolean(self::DISTRIBUTE_VARIABLE, false);
    }

    private function isSuccessfulHelperSpan(SpanDataInterface $span): bool
    {
        return $span->getInstrumentationScope()->getName() === self::PDO_SCOPE
            && in_array($span->getName(), self::HELPER_SPANS, true)
            && $span->getStatus()->getCode() !== StatusCode::STATUS_ERROR;
    }
}
