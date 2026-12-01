<?php

declare(strict_types=1);

// The canary application that RoadRunner serves, with a runtime and runner of its own.

use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryKernel;

$_SERVER['APP_RUNTIME_OPTIONS'] = ['disable_dotenv' => true];

require dirname(__DIR__, 3) . '/vendor/autoload_runtime.php';

return static fn(): CanaryKernel => new CanaryKernel((string) getenv('CANARY_APP'));
