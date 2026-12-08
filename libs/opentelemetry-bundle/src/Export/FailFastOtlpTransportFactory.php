<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use OpenTelemetry\SDK\Common\Configuration\Configuration;
use OpenTelemetry\SDK\Common\Configuration\Variables;
use OpenTelemetry\SDK\Common\Export\TransportFactoryInterface;
use OpenTelemetry\SDK\Common\Export\TransportInterface;
use OpenTelemetry\SDK\Registry;

/**
 * @internal
 */
class FailFastOtlpTransportFactory implements TransportFactoryInterface
{
    private const COMMAND_LINE_TIMEOUT_SECONDS = 3.0;
    private const DEFAULT_TIMEOUT_SECONDS = 0.2;
    private const MAX_RETRIES = 0;

    /**
     * @param array<string, string|list<string>> $headers
     * @param string|string[]|null $compression
     */
    public function create(
        string $endpoint,
        string $contentType,
        array $headers = [],
        $compression = null,
        float $timeout = 10.,
        int $retryDelay = 100,
        int $maxRetries = 3,
        ?string $cacert = null,
        ?string $cert = null,
        ?string $key = null,
    ): TransportInterface {
        return Registry::transportFactory($this->getProtocol())->create(
            $endpoint,
            $contentType,
            $headers,
            $compression,
            $this->isTimeoutConfigured() ? $timeout : $this->getDefaultTimeout(),
            $retryDelay,
            self::MAX_RETRIES,
            $cacert,
            $cert,
            $key,
        );
    }

    private function getProtocol(): string
    {
        return Configuration::has(Variables::OTEL_EXPORTER_OTLP_TRACES_PROTOCOL)
            ? Configuration::getEnum(Variables::OTEL_EXPORTER_OTLP_TRACES_PROTOCOL)
            : Configuration::getEnum(Variables::OTEL_EXPORTER_OTLP_PROTOCOL);
    }

    private function getDefaultTimeout(): float
    {
        // the process of a RoadRunner worker, which sets RR_MODE, serves requests
        return PHP_SAPI === 'cli' && getenv('RR_MODE') === false
            ? self::COMMAND_LINE_TIMEOUT_SECONDS
            : self::DEFAULT_TIMEOUT_SECONDS;
    }

    private function isTimeoutConfigured(): bool
    {
        return Configuration::has(Variables::OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)
            || Configuration::has(Variables::OTEL_EXPORTER_OTLP_TIMEOUT);
    }
}
