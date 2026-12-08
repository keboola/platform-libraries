<?php

declare(strict_types=1);

// Writes the headers of each request to HEADERS_DIRECTORY, in a file named after the path.
$uri = $_SERVER['REQUEST_URI'];
assert(is_string($uri));
$headers = (array) getallheaders();
$path = str_replace('/', '_', ltrim((string) parse_url($uri, PHP_URL_PATH), '/'));
file_put_contents(
    sprintf('%s/%s.json', getenv('HEADERS_DIRECTORY'), $path),
    json_encode(array_change_key_case($headers)),
);
echo 'ok';
