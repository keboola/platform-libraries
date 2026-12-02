<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

class Ping
{
    public function __construct(public string $text = '')
    {
    }
}
