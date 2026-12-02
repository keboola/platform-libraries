<?php

declare(strict_types=1);

// The canary application behind a web server.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryKernel;
use Symfony\Component\HttpFoundation\Request;

$kernel = new CanaryKernel((string) getenv('CANARY_APP'));
$request = Request::createFromGlobals();
$response = $kernel->handle($request);
$response->send();
$kernel->terminate($request, $response);
