<?php

declare(strict_types=1);

// Router of the fake Connection (`php -S`): records every request and answers per scenario.json.

$dir = (string) getenv('FAKE_CONNECTION_DIR');
$scenario = json_decode((string) file_get_contents($dir . '/scenario.json'), true);
assert(is_array($scenario));

$path = (string) parse_url((string) $_SERVER['REQUEST_URI'], PHP_URL_PATH);
$headers = array_change_key_case(getallheaders(), CASE_LOWER);
$body = (string) file_get_contents('php://input');

file_put_contents(
    $dir . '/requests.jsonl',
    json_encode(['path' => $path, 'headers' => $headers, 'body' => $body]) . "\n",
    FILE_APPEND | LOCK_EX,
);

$exchangeCount = substr_count(
    (string) file_get_contents($dir . '/requests.jsonl'),
    'assertions\/exchange',
);

$respond = static function (int $status, array $data): void {
    http_response_code($status);
    header('Content-Type: application/json');
    echo json_encode($data);
};

$detail = [
    'id' => '123',
    'description' => 'test',
    'token' => 'storage-token-value-that-must-be-dropped',
    'owner' => ['id' => $scenario['projectId'], 'name' => 'project', 'features' => ['queuev2']],
    'admin' => ['id' => 7, 'role' => $scenario['role']],
];

switch ($path) {
    case '/manage/internal/auth-bridge/assertions/exchange':
        if ($exchangeCount > $scenario['exchangeFailsAfter']) {
            $respond($scenario['exchangeStatus'], ['error' => 'secret upstream text', 'code' => 'some.code']);
            return;
        }
        $payload = rtrim(strtr(base64_encode((string) json_encode(['exp' => 0])), '+/', '-_'), '=');
        $respond(200, [
            'access_token' => sprintf('kbc_txn_head.%s.exchange%d', $payload, $exchangeCount),
            'token_type' => 'N_A',
            'expires_in' => 300,
            'projectId' => $scenario['projectId'],
            'tokenDetail' => $detail,
        ]);
        return;
    case '/manage/tokens/verify':
        $sender = ['id' => 1, 'description' => 'calling service', 'scopes' => $scenario['senderScopes']];
        $respond($scenario['senderStatus'], $sender);
        return;
    case '/v2/storage/tokens/verify':
        $respond($scenario['verifyStatus'], $detail);
        return;
    case '/v2/storage/dev-branches/':
        $respond(200, [['id' => 456, 'name' => 'Main', 'isDefault' => true, 'created' => '2026-01-01']]);
        return;
    case '/v2/storage/redirect':
        header('Location: ' . $scenario['redirectTo'], true, 302);
        return;
    default:
        $respond(200, []);
}
