<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Service;

use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\HttpKernel;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\HttpKernel\TerminableInterface;

/**
 * What the application kernel of a service is to the HttpKernel: the runner calls it, and it calls the HttpKernel.
 */
class OuterKernel implements HttpKernelInterface, TerminableInterface
{
    public function __construct(private readonly HttpKernel $kernel)
    {
    }

    public function handle(Request $request, int $type = self::MAIN_REQUEST, bool $catch = true): Response
    {
        return $this->kernel->handle($request, $type, $catch);
    }

    public function terminate(Request $request, Response $response): void
    {
        $this->kernel->terminate($request, $response);
    }
}
