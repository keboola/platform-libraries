<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Service;

use Spiral\RoadRunner\Http\HttpWorker;
use Spiral\RoadRunner\Worker;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\HttpKernel\TerminableInterface;
use Symfony\Component\Runtime\RunnerInterface;
use Throwable;

/**
 * A runner without PSR-7: it takes the requests from the HTTP worker of RoadRunner, as some bundles do.
 */
class HttpWorkerRunner implements RunnerInterface
{
    public function __construct(private readonly HttpKernelInterface $kernel)
    {
    }

    public function run(): int
    {
        $worker = new HttpWorker(Worker::create());

        while ($request = $worker->waitRequest()) {
            try {
                $sfRequest = Request::create($request->uri, $request->method);
                foreach ($request->headers as $name => $values) {
                    $sfRequest->headers->set((string) $name, $values);
                }
                $sfResponse = $this->kernel->handle($sfRequest);
                $worker->respond($sfResponse->getStatusCode(), (string) $sfResponse->getContent());
                if ($this->kernel instanceof TerminableInterface) {
                    $this->kernel->terminate($sfRequest, $sfResponse);
                }
            } catch (Throwable $e) {
                $worker->getWorker()->error((string) $e);
            }
        }

        return 0;
    }
}
