<?php

declare(strict_types=1);

// the oldest versions of some packages raise deprecations while they load, which would be part of the response
error_reporting(E_ALL & ~E_DEPRECATED);

require dirname(__DIR__, 3) . '/vendor/autoload.php';

use Keboola\OpenTelemetryBundle\Process\SignalExit;

echo json_encode(SignalExit::install());
