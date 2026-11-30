<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\SDK\Common\Configuration\Configuration;
use OpenTelemetry\SDK\Common\Configuration\Resolver\CompositeResolver;
use OpenTelemetry\SDK\Common\Configuration\Variables;
use OpenTelemetry\SDK\Registry;
use OpenTelemetry\SDK\Sdk;

/**
 * Sets up the SDK. Runs while Composer loads the autoloader, after the SDK and before it builds its providers,
 * which it does on first use.
 */
class Bootstrap
{
    use LogsMessagesTrait;

    private const UNSUPPORTED_AUTO_ROOT_SPAN = 'OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN';

    public static function register(): void
    {
        if (Sdk::isDisabled()) {
            return;
        }

        CompositeResolver::instance()->addResolver(new PackageDefaults());
        // replaces the factory of exporter-otlp, whichever of the two registers first
        Registry::registerSpanExporterFactory('otlp', OtlpSpanExporterFactory::class, true);
        ShutdownSpanCloser::register();

        if (PHP_SAPI === 'cli' || PHP_SAPI === 'phpdbg') {
            Clock::setDefault(new WallClock());
        }

        self::warnAboutUnsupportedSettings();
    }

    private static function warnAboutUnsupportedSettings(): void
    {
        // Both build the exporter without the factory registered above.
        $unsupported = [];
        if (Configuration::getBoolean(self::UNSUPPORTED_AUTO_ROOT_SPAN, false)) {
            $unsupported[] = self::UNSUPPORTED_AUTO_ROOT_SPAN;
        }
        if (Configuration::has(Variables::OTEL_CONFIG_FILE)) {
            $unsupported[] = Variables::OTEL_CONFIG_FILE;
        }

        foreach ($unsupported as $variable) {
            self::logWarning($variable . ' is not supported: spans can be exported without redaction');
        }
    }
}
