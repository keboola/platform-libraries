<?php

declare(strict_types=1);

// The router of the PHP built-in web server that OtlpReceiver starts: it stores the body of every request. It
// answers GET /name with the name of its directory, which tells the receiver that this is its own server.
$directory = (string) getenv('KEBOOLA_OTLP_RECEIVER_DIRECTORY');
/** @var string $uri */
$uri = $_SERVER['REQUEST_URI'];
if ($_SERVER['REQUEST_METHOD'] === 'GET' && $uri === '/name') {
    echo basename($directory);

    return;
}

$body = (string) file_get_contents('php://input');
if (($_SERVER['HTTP_CONTENT_ENCODING'] ?? '') === 'gzip') {
    $body = (string) gzdecode($body);
}

// renamed when written, so that a reader never sees a part of a request
$file = sprintf('%s/%020d-%s', $directory, hrtime(true), rawurlencode((string) parse_url($uri, PHP_URL_PATH)));
file_put_contents($file . '.part', $body);
rename($file . '.part', $file . '.request');

header('Content-Type: application/x-protobuf');
