<?php

declare(strict_types=1);

require dirname(__DIR__, 3) . '/vendor/autoload.php';

use OpenTelemetry\API\Common\Time\Clock;

echo Clock::getDefault()::class;
