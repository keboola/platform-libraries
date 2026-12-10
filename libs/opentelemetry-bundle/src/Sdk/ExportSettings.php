<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use Keboola\OpenTelemetryBundle\Export\CircuitBreakingSpanExporter;
use Keboola\OpenTelemetryBundle\Redaction\RedactionAreas;

/**
 * The settings of the span exporters and of the span limit, read once while Composer loads the package (record
 * 0028). A .env file that Symfony Dotenv loads later, and putenv() after that, change nothing: the SDK builds its
 * exporter on first use, after them, and a service must not be able to reduce redaction that way.
 *
 * @internal
 */
final class ExportSettings
{
    public const REDACTION = 'KBC_OTEL_REDACTION';
    public const BREAKER = 'KBC_OTEL_EXPORT_BREAKER';
    public const BREAKER_PAUSE = 'KBC_OTEL_EXPORT_BREAKER_PAUSE';
    public const MAX_BREAKER_PAUSE_SECONDS = 86400;
    public const SPAN_LIMIT = 'KBC_OTEL_SPAN_LIMIT';
    public const DEFAULT_SPAN_LIMIT = 1000;
    public const MAX_SPAN_LIMIT = 1000000;

    private static ?self $current = null;

    private function __construct(
        public readonly RedactionAreas $redaction,
        public readonly bool $breaker,
        public readonly int $breakerPauseSeconds,
        public readonly ?int $spanLimit,
    ) {
    }

    public static function read(): void
    {
        self::$current = self::create();
    }

    private static function create(): self
    {
        return new self(
            RedactionAreas::fromSetting(Switches::value(self::REDACTION)),
            Switches::isOn(self::BREAKER, true),
            Switches::positiveInteger(
                self::BREAKER_PAUSE,
                CircuitBreakingSpanExporter::DEFAULT_PAUSE_SECONDS,
                self::MAX_BREAKER_PAUSE_SECONDS,
            ),
            self::spanLimit(),
        );
    }

    private static function spanLimit(): ?int
    {
        $value = Switches::value(self::SPAN_LIMIT);
        // php.ini makes an empty value of an unquoted off
        if ($value !== null && in_array(strtolower(trim($value)), ['', '0', 'off'], true)) {
            return null;
        }

        return Switches::positiveInteger(self::SPAN_LIMIT, self::DEFAULT_SPAN_LIMIT, self::MAX_SPAN_LIMIT);
    }

    /**
     * Reads the settings when nothing did yet, such as in a process where the package was not loaded by Composer.
     */
    public static function current(): self
    {
        return self::$current ??= self::create();
    }

    /**
     * For tests: forgets what was read.
     */
    public static function reset(): void
    {
        self::$current = null;
    }
}
