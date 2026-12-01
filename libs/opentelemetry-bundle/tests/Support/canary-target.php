<?php

declare(strict_types=1);

// The service that the canary scenario calls. It answers with canaries in its headers and body.
require dirname(__DIR__, 2) . '/vendor/autoload.php';

use Keboola\OpenTelemetryBundle\Tests\Support\Canary\Canaries;

header('Set-Cookie: session=' . Canaries::get('response.header.cookie'));
header('X-Auth-Token: ' . Canaries::get('response.header.token'));
header('X-Note: ' . Canaries::get('response.header.plain'));
/** @var string $uri */
$uri = $_SERVER['REQUEST_URI'];
if (str_starts_with($uri, '/fail-client/')) {
    // the exception of this answer stays on the client span
    http_response_code(500);
    echo Canaries::get('client.body') . ' is what the target says';
} elseif (str_starts_with($uri, '/fail/')) {
    http_response_code(500);
    echo Canaries::get('response.body') . ' is what the target says';
} else {
    echo 'fine';
}
