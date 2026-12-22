<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Routing;

use RuntimeException;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\HttpKernelInterface;

class RoutingTestController
{
    public function __construct(private readonly HttpKernelInterface $httpKernel)
    {
    }

    public function show(): Response
    {
        return new Response('ok');
    }

    public function fail(): Response
    {
        throw new RuntimeException('controller failed');
    }

    public function forward(Request $request): Response
    {
        $subRequest = $request->duplicate(attributes: ['_controller' => self::class . '::show']);

        return $this->httpKernel->handle($subRequest, HttpKernelInterface::SUB_REQUEST);
    }
}
