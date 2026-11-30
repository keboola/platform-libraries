<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\RoadRunner;

use Keboola\OpenTelemetryBundle\UnitBoundary;
use Nyholm\Psr7\Factory\Psr17Factory;
use Spiral\RoadRunner\Http\PSR7Worker;
use Spiral\RoadRunner\Http\PSR7WorkerInterface;
use Spiral\RoadRunner\Worker;
use Symfony\Bridge\PsrHttpMessage\Factory\HttpFoundationFactory;
use Symfony\Bridge\PsrHttpMessage\Factory\PsrHttpFactory;
use Symfony\Bridge\PsrHttpMessage\HttpFoundationFactoryInterface;
use Symfony\Bridge\PsrHttpMessage\HttpMessageFactoryInterface;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\HttpKernel\TerminableInterface;
use Symfony\Component\Runtime\RunnerInterface;
use Throwable;

/**
 * Serves requests of RoadRunner with a Symfony kernel. Each request is one unit of work (record 0018).
 *
 * Based on runtime/roadrunner-symfony-nyholm 1.0.0, Copyright (c) Tobias Nyholm, MIT license.
 */
class Runner implements RunnerInterface
{
    private readonly Psr17Factory $psrFactory;
    private readonly HttpFoundationFactoryInterface $httpFoundationFactory;
    private readonly HttpMessageFactoryInterface $httpMessageFactory;

    public function __construct(
        private readonly HttpKernelInterface $kernel,
        ?HttpFoundationFactoryInterface $httpFoundationFactory = null,
        ?HttpMessageFactoryInterface $httpMessageFactory = null,
        private readonly ?PSR7WorkerInterface $worker = null,
    ) {
        $this->psrFactory = new Psr17Factory();
        $this->httpFoundationFactory = $httpFoundationFactory ?? new HttpFoundationFactory();
        $this->httpMessageFactory = $httpMessageFactory ?? new PsrHttpFactory(
            $this->psrFactory,
            $this->psrFactory,
            $this->psrFactory,
            $this->psrFactory,
        );
    }

    public function run(): int
    {
        $worker = $this->worker
            ?? new PSR7Worker(Worker::create(), $this->psrFactory, $this->psrFactory, $this->psrFactory);

        while ($request = $worker->waitRequest()) {
            $unit = UnitBoundary::begin();
            try {
                $sfRequest = $this->httpFoundationFactory->createRequest($request);
                $sfResponse = $this->kernel->handle($sfRequest);
                $worker->respond($this->httpMessageFactory->createResponse($sfResponse));
            } catch (Throwable $e) {
                $worker->getWorker()->error((string) $e);
            } finally {
                // A handled request must terminate even if response conversion or delivery failed.
                if (isset($sfRequest, $sfResponse) && $this->kernel instanceof TerminableInterface) {
                    try {
                        $this->kernel->terminate($sfRequest, $sfResponse);
                    } catch (Throwable $e) {
                        // The worker already received a response or error; do not answer it twice.
                        @file_put_contents('php://stderr', $e . PHP_EOL, FILE_APPEND);
                    }
                }

                // Don't retain request bodies while waiting for the next request.
                unset($request, $sfRequest, $sfResponse);

                // after terminate(): the span of the request ends there
                $unit->end();
            }
        }

        return 0;
    }
}
