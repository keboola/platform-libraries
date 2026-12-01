<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

class Batched
{
    public function __construct(public string $text = '')
    {
    }
}
