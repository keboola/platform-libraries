<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Psr\Log\LoggerInterface;

class LoggerHolder
{
    public function __construct(public readonly LoggerInterface $logger)
    {
    }
}
