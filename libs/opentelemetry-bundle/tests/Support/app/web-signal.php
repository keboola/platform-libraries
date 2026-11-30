<?php

declare(strict_types=1);

require dirname(__DIR__, 3) . '/vendor/autoload.php';

use Keboola\OpenTelemetryBundle\Process\SignalExit;

echo json_encode(SignalExit::install());
