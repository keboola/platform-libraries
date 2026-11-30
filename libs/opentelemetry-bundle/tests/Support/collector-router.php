<?php

declare(strict_types=1);

/** @var string $uri */
$uri = $_SERVER['REQUEST_URI'];
$path = str_replace('/', '_', ltrim((string) parse_url($uri, PHP_URL_PATH), '/'));

file_put_contents(
    sprintf('%s/%020d-%s', getenv('COLLECTOR_DIRECTORY'), hrtime(true), $path),
    file_get_contents('php://input'),
);
usleep((int) getenv('COLLECTOR_DELAY_MILLISECONDS') * 1000);
if (str_starts_with($path, 'fail')) {
    http_response_code(500);
    echo 'response body SECRET-CANARY-body';
} else {
    header('Content-Type: application/x-protobuf');
}
