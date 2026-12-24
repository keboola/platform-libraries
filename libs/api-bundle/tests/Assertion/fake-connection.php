<?php

declare(strict_types=1);

// Router of the fake Connection (`php -S`): records every request and answers per scenario.json.

$dir = (string) getenv('FAKE_CONNECTION_DIR');
$scenario = json_decode((string) file_get_contents($dir . '/scenario.json'), true);
assert(is_array($scenario));
['senderStatus' => $senderStatus, 'verifyStatus' => $verifyStatus, 'exchangeStatus' => $exchangeStatus] = $scenario;
['redirectTo' => $redirectTo] = $scenario;
assert(is_int($senderStatus) && is_int($verifyStatus) && is_int($exchangeStatus) && is_string($redirectTo));

$uri = $_SERVER['REQUEST_URI'];
assert(is_string($uri));
$path = (string) parse_url($uri, PHP_URL_PATH);
$headers = array_change_key_case((array) getallheaders(), CASE_LOWER);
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
];
// A null role stands for a token detail without `admin`, as a projected token has it.
if ($scenario['role'] !== null) {
    $detail['admin'] = ['id' => 7, 'role' => $scenario['role']];
}
assert(is_array($scenario['detail']));
$detail = array_merge($detail, $scenario['detail']);

switch ($path) {
    case '/manage/internal/auth-bridge/assertions/exchange':
        if (is_int($scenario['exchangeDelay'])) {
            sleep($scenario['exchangeDelay']);
        }
        if ($exchangeCount > $scenario['exchangeFailsAfter']) {
            if ($exchangeStatus === 302) {
                header('Location: ' . $redirectTo, true, 302);
                return;
            }
            $respond($exchangeStatus, ['error' => 'secret upstream text', 'code' => $scenario['exchangeCode']]);
            return;
        }
        // Connection takes an app pod only, and its assertion acts with the roles of an account.
        $subjectToken = $headers['x-subject-token'] ?? '';
        assert(is_string($subjectToken));
        $subject = explode('.', $subjectToken);
        $claims = json_decode((string) base64_decode(strtr($subject[1] ?? '', '-_', '+/'), true), true);
        $name = is_array($claims) ? ($claims['sub'] ?? null) : null;
        $isPod = str_starts_with($subject[0], 'Bearer head')
            && is_string($name) && str_starts_with($name, 'system:serviceaccount:');
        if ($isPod) {
            if (($detail['principalKind'] ?? 'appPod') !== 'appPod') {
                $respond(403, ['error' => 'secret upstream text', 'code' => 'auth.podIdentityRefused']);
                return;
            }
            unset($detail['admin'], $detail['principalKind']);
            $detail['isCustomRoleToken'] = true;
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
        $respond($senderStatus, $sender);
        return;
    case '/v2/storage/tokens/verify':
        if (is_int($scenario['retryAfter'])) {
            header('Retry-After: ' . $scenario['retryAfter']);
        }
        $respond($verifyStatus, $detail);
        return;
    case '/v2/storage/dev-branches/':
        $respond(200, [['id' => 456, 'name' => 'Main', 'isDefault' => true, 'created' => '2026-01-01']]);
        return;
    case '/manage/internal/auth-bridge/resolve-storage-token':
        $respond(200, ['storageToken' => 'resolved-storage-token', 'tokenDetail' => $detail]);
        return;
    case '/manage/internal/authz/check':
        if (is_int($scenario['authzDelayMs'])) {
            usleep($scenario['authzDelayMs'] * 1000);
        }
        $asked = json_decode($body, true);
        // Unless the scenario says what to answer, what the endpoint refuses is refused here too.
        if ($scenario['authzAnswer'] === null && $scenario['authzStatus'] === 200) {
            if (!is_array($asked) || !is_string($asked['clientIp'] ?? null)) {
                $respond(400, [
                    'error' => 'secret upstream text',
                    'code' => 'validation.failed',
                    'errors' => [['key' => 'clientIp']],
                ]);
                return;
            }
            $subjectToken = $headers['x-subject-token'] ?? '';
            assert(is_string($subjectToken));
            // only a personal access token or a session token can be asked about
            if (preg_match('/^Bearer kbc_(pat|at)_/', $subjectToken) !== 1) {
                $respond(400, ['error' => 'secret upstream text', 'code' => 'authz.subjectNotSupported']);
                return;
            }
        }
        $results = [];
        foreach (is_array($asked) && is_array($asked['checks']) ? $asked['checks'] : [] as $check) {
            assert(is_array($check));
            $results[] = ['action' => $check['action'], 'decision' => 'allow', 'somethingNew' => 1];
        }
        $status = $scenario['authzStatus'];
        assert(is_int($status));
        if ($status === 302) {
            header('Location: ' . $redirectTo, true, 302);
            return;
        }
        $answer = $scenario['authzAnswer']
            ?? ['catalogRevision' => 1, 'enforced' => true, 'results' => $results];
        assert(is_array($answer));
        $respond($status, $answer);
        return;
    case '/v2/storage/redirect':
        header('Location: ' . $redirectTo, true, 302);
        return;
    default:
        $respond(200, []);
}
