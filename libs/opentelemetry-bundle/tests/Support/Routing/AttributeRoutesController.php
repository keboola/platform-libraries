<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Routing;

use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

class AttributeRoutesController
{
    // Symfony names these `listed` and `listed.1`, and the second one has `_locale` 1
    #[Route(['/first/{id}', '/second/{id}'], name: 'listed')] // @phpstan-ignore argument.type (a list works too)
    public function listed(): Response
    {
        return new Response('ok');
    }
}
