<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle;

use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\BuildWarningsPass;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\DecorateJsonFormatterPass;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\ExportTestLoggerPass;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\WrapMessengerSerializersPass;
use Keboola\OpenTelemetryBundle\DependencyInjection\KeboolaOpenTelemetryExtension;
use Keboola\OpenTelemetryBundle\Naming\Attr;
use Symfony\Component\DependencyInjection\Compiler\PassConfig;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\HttpKernel\Bundle\Bundle;

class KeboolaOpenTelemetryBundle extends Bundle
{
    /** The tracer whose instrumentation scope is `app_name`, also the autowiring alias of `TracerInterface` */
    public const TRACER_SERVICE_ID = 'keboola_open_telemetry.tracer';

    /**
     * The file in which TelemetryExportTestCase asks the bundle to say that it booted.
     *
     * @internal
     */
    public const EXPORT_CHECK_FILE_VARIABLE = 'KBC_OTEL_EXPORT_CHECK_FILE';

    public function boot(): void
    {
        parent::boot();
        $this->answerTheExportTest();

        // A container that was cached before the bundle was added has no such parameter. Booting it must not
        // fail, so that cache:clear can build the new one.
        if ($this->container?->hasParameter(KeboolaOpenTelemetryExtension::APP_NAME_PARAMETER) !== true) {
            return;
        }

        /** @var string $appName */
        $appName = $this->container->getParameter(KeboolaOpenTelemetryExtension::APP_NAME_PARAMETER);
        Attr::setAppName($appName);
    }

    private function answerTheExportTest(): void
    {
        $file = getenv(self::EXPORT_CHECK_FILE_VARIABLE);
        if (is_string($file) && $file !== ''
            && $this->container?->hasParameter('kernel.environment') === true
            && $this->container->getParameter('kernel.environment') === 'test'
            // an application must not fail on it, also not one whose error handler throws on a warning
            && is_writable($file)
        ) {
            file_put_contents($file, 'booted');
        }
    }

    public function build(ContainerBuilder $container): void
    {
        parent::build($container);

        $container->addCompilerPass(new BuildWarningsPass());
        $container->addCompilerPass(new WrapMessengerSerializersPass());
        // after the pass of HttpKernel (-32) that adds the logger of an application without MonologBundle
        $container->addCompilerPass(new ExportTestLoggerPass(), PassConfig::TYPE_BEFORE_OPTIMIZATION, -64);
        // a child definition has no class before the optimization passes
        $container->addCompilerPass(new DecorateJsonFormatterPass(), PassConfig::TYPE_BEFORE_REMOVING);
    }
}
