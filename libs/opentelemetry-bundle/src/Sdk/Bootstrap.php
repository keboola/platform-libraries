<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use Keboola\OpenTelemetryBundle\Console\ConsoleRunSpan;
use Keboola\OpenTelemetryBundle\Export\ConsoleSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Export\OtlpStdoutSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Messenger\ConsumeSpanAttributes;
use Keboola\OpenTelemetryBundle\RoadRunner\WorkerLoopHook;
use Keboola\OpenTelemetryBundle\Sdk\Suppression\ExcludedRequest;
use Keboola\OpenTelemetryBundle\Sdk\Suppression\RootClientSuppressionLoader;
use Keboola\OpenTelemetryBundle\Tracing\WithSpanHooks;
use Nevay\SPI\ServiceLoader;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\API\Configuration\ConfigEnv\EnvComponentLoader;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\SDK\Common\Configuration\Configuration;
use OpenTelemetry\SDK\Common\Configuration\Resolver\CompositeResolver;
use OpenTelemetry\SDK\Common\Configuration\Variables;
use OpenTelemetry\SDK\ConfigEnv\Distribution\DistributionConfigurationSdk;
use OpenTelemetry\SDK\ConfigEnv\Trace\SpanSuppressionStrategySemConv;
use OpenTelemetry\SDK\ConfigEnv\Trace\SpanSuppressionStrategySpanKind;
use OpenTelemetry\SDK\Registry;
use OpenTelemetry\SDK\Sdk;

/**
 * Sets up the SDK. Runs while Composer loads the autoloader, after the SDK and before it builds its providers,
 * which it does on first use.
 *
 * @internal
 */
class Bootstrap
{
    use LogsMessagesTrait;

    private const SUPPRESSION_STRATEGY = 'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY';

    private const SPAN_SUPPRESSION_LOADERS = [
        SpanSuppressionStrategySemConv::class,
        SpanSuppressionStrategySpanKind::class,
        DistributionConfigurationSdk::class,
    ];

    /** The switches of the transaction span. The SDK deprecates the last one. */
    private const TRANSACTION_SPAN_CLI = 'OTEL_PHP_TRANSACTION_SPAN_ENABLED_CLI';
    private const TRANSACTION_SPAN_WEB = 'OTEL_PHP_TRANSACTION_SPAN_ENABLED';
    private const TRANSACTION_SPAN_WEB_ALIAS = 'OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN';

    public static function register(): void
    {
        // also without an SDK: the instrumentations attach scopes then too
        WorkerLoopHook::register();

        if (Sdk::isDisabled()) {
            return;
        }

        $ownStrategy = Configuration::has(self::SUPPRESSION_STRATEGY)
            ? Configuration::getString(self::SUPPRESSION_STRATEGY) === RootClientSuppressionLoader::NAME
            : null;
        $hasRootClientStrategy = self::registerSpanSuppression();
        CompositeResolver::instance()->addResolver(
            new PackageDefaults($hasRootClientStrategy ? RootClientSuppressionLoader::NAME : 'spankind'),
        );
        ExportSettings::read();
        // each replaces the factory of the SDK or exporter-otlp, whichever of the two registers first
        Registry::registerSpanExporterFactory('otlp', OtlpSpanExporterFactory::class, true);
        Registry::registerSpanExporterFactory('console', ConsoleSpanExporterFactory::class, true);
        Registry::registerSpanExporterFactory('otlp/stdout', OtlpStdoutSpanExporterFactory::class, true);
        ShutdownSpanCloser::register();
        WithSpanHooks::register();
        ConsumeSpanAttributes::register();
        ConsoleRunSpan::register();
        if (self::isAutoloadOn()) {
            ExcludedRequest::register();
        }

        if (PHP_SAPI === 'cli' || PHP_SAPI === 'phpdbg') {
            Clock::setDefault(new WallClock());
        }

        self::warnAboutUnsupportedSettings();
        if ($ownStrategy === false) {
            self::logWarning(
                'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY is not ' . RootClientSuppressionLoader::NAME
                . ': client spans without a parent are made, and dropped when they are exported, there is no'
                . ' span limit, and excluded URLs are not applied to each request of a worker',
            );
        }
    }

    /**
     * The SDK finds these through the tbachert/spi Composer plugin. A service need not allow the plugin: what it
     * has registered is not registered again.
     */
    private static function registerSpanSuppression(): bool
    {
        foreach (self::SPAN_SUPPRESSION_LOADERS as $loader) {
            if (!ServiceLoader::register(EnvComponentLoader::class, $loader)) {
                self::logWarning('Cannot register ' . $loader . ': the span suppression may be off');
            }
        }
        if (ServiceLoader::register(EnvComponentLoader::class, RootClientSuppressionLoader::class)) {
            return true;
        }
        self::logWarning(
            'Cannot register ' . RootClientSuppressionLoader::class
            . ': client spans without a parent are made, and dropped when they are exported',
        );

        return false;
    }

    private static function warnAboutUnsupportedSettings(): void
    {
        // Each of these builds the exporter without the factory registered above.
        $unsupported = [];
        $transactionSpan = self::enabledTransactionSpan();
        if ($transactionSpan !== null) {
            $unsupported[] = $transactionSpan;
        }
        if (self::isAutoloadOn() && Configuration::has(Variables::OTEL_CONFIG_FILE)) {
            $unsupported[] = Variables::OTEL_CONFIG_FILE;
        }

        foreach ($unsupported as $variable) {
            self::logWarning($variable . ' is not supported: spans can be exported without redaction');
        }
        // a span this early means that the SDK has built its exporter, whatever made it do so
        if (Span::getCurrent()->getContext()->isValid()) {
            self::logWarning(
                'A span is already active while Composer loads the package: spans can be exported without redaction',
            );
        }
    }

    private static function isAutoloadOn(): bool
    {
        return Configuration::getBoolean(Variables::OTEL_PHP_AUTOLOAD_ENABLED, false);
    }

    /**
     * The switch that makes the SDK start a span while it is loaded, by the rule of its AutoRootSpan.
     */
    private static function enabledTransactionSpan(): ?string
    {
        if (!self::isAutoloadOn()) {
            return null;
        }

        if (PHP_SAPI === 'cli' && empty($_SERVER['REQUEST_METHOD'])) {
            $switch = self::TRANSACTION_SPAN_CLI;
        } else {
            $switch = Configuration::has(self::TRANSACTION_SPAN_WEB)
                ? self::TRANSACTION_SPAN_WEB
                : self::TRANSACTION_SPAN_WEB_ALIAS;
        }

        return Configuration::getBoolean($switch, false) ? $switch : null;
    }
}
