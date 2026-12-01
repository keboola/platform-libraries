<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use Symfony\Component\HttpKernel\Event\RequestEvent;

/**
 * Takes the place of the controller of the application. What it throws reaches the kernel.
 */
class CanaryRequestListener
{
    public function __construct(private readonly Scenario $scenario)
    {
    }

    public function __invoke(RequestEvent $event): void
    {
        if (!$event->isMainRequest()) {
            return;
        }
        $event->getRequest()->attributes->set('_route', 'canary');
        $this->scenario->run();
    }
}
