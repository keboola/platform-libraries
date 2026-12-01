<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Service;

use Nyholm\Psr7\Factory\Psr17Factory;
use OpenTelemetry\API\Globals;
use OpenTelemetry\SDK\Trace\TracerProviderInterface;
use Spiral\RoadRunner\Http\PSR7Worker;
use Spiral\RoadRunner\Worker;
use Symfony\Bridge\PsrHttpMessage\Factory\HttpFoundationFactory;
use Symfony\Bridge\PsrHttpMessage\Factory\PsrHttpFactory;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\HttpKernel\TerminableInterface;
use Symfony\Component\Runtime\RunnerInterface;
use Throwable;

/**
 * A runner as services write it, on the PSR-7 worker of RoadRunner.
 */
class Psr7Runner implements RunnerInterface
{
    public function __construct(
        private readonly HttpKernelInterface $kernel,
        // what a runner did that exported the spans itself
        private readonly bool $flushes,
    ) {
    }

    public function run(): int
    {
        $psrFactory = new Psr17Factory();
        $httpFoundationFactory = new HttpFoundationFactory();
        $httpMessageFactory = new PsrHttpFactory($psrFactory, $psrFactory, $psrFactory, $psrFactory);
        $worker = new PSR7Worker(Worker::create(), $psrFactory, $psrFactory, $psrFactory);

        while ($request = $worker->waitRequest()) {
            try {
                $sfRequest = $httpFoundationFactory->createRequest($request);
                $sfResponse = $this->kernel->handle($sfRequest);
                $worker->respond($httpMessageFactory->createResponse($sfResponse));
            } catch (Throwable $e) {
                $worker->getWorker()->error((string) $e);
            } finally {
                if (isset($sfRequest, $sfResponse) && $this->kernel instanceof TerminableInterface) {
                    try {
                        $this->kernel->terminate($sfRequest, $sfResponse);
                    } catch (Throwable $e) {
                        file_put_contents('php://stderr', $e . PHP_EOL, FILE_APPEND);
                    }
                }
                unset($request, $sfRequest, $sfResponse);

                $tracerProvider = Globals::tracerProvider();
                if ($this->flushes && $tracerProvider instanceof TracerProviderInterface) {
                    $tracerProvider->forceFlush();
                }
            }
        }

        return 0;
    }
}
