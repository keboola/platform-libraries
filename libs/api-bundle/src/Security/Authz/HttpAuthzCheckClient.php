<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\Authz;

use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Exception\GuzzleException;
use GuzzleHttp\Psr7\Request;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTransport;
use Keboola\ApiBundle\Security\StorageApiToken\PodIdentity;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\Authz\AuthzDecision;
use Keboola\PermissionChecker\Exception\AuthzSubjectInvalidException;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use Psr\Http\Message\ResponseInterface;
use Psr\Log\LoggerInterface;
use RuntimeException;
use SensitiveParameter;
use Symfony\Component\HttpFoundation\RequestStack;

/**
 * `POST /manage/internal/authz/check` of Connection, asked with the identity of this service about the credential
 * the user sent. No exception thrown here chains one of the HTTP client, whose request holds both credentials.
 */
final class HttpAuthzCheckClient implements AuthzClientInterface
{
    private const PATH = '/manage/internal/authz/check';
    private const SUBJECT_INVALID_CODE = 'authz.subjectInvalid';
    /** The call changes nothing, so it may be repeated once. */
    private const DECIDING_ATTEMPTS = 2;

    public function __construct(
        private readonly string $connectionUrl,
        private readonly RequestAuthenticatorInterface $serviceIdentity,
        private readonly RequestStack $requestStack,
        private readonly string $userAgent,
        private readonly float $timeout,
        private readonly float $compareTimeout,
        private readonly LoggerInterface $logger,
    ) {
    }

    public function check(BaseStorageApiToken $token, array $checks, bool $compareOnly): array
    {
        $subject = $token instanceof StorageApiToken ? $token->getAuthzSubject() : null;
        $clientIp = $this->requestStack->getMainRequest()?->getClientIp();
        $projectId = (int) $token->getProjectId();
        if ($subject === null || PodIdentity::isPodToken($subject) || $clientIp === null || $projectId <= 0) {
            $this->logger->warning('Authorization cannot be checked for this request.', [
                'hasCredential' => $subject !== null,
                'hasClientIp' => $clientIp !== null,
                'projectId' => $projectId,
            ]);
            throw new AuthzUnavailableException();
        }

        $body = json_encode([
            'projectId' => $projectId,
            'clientIp' => $clientIp,
            'checks' => array_map(static fn(AuthzCheck $check) => $check->toArray(), $checks),
        ], JSON_THROW_ON_ERROR);

        $response = $this->send($subject, $body, $compareOnly);

        return $this->parse($response, count($checks), $compareOnly);
    }

    private function send(
        #[SensitiveParameter]
        string $subject,
        string $body,
        bool $compareOnly,
    ): ResponseInterface {
        $attempts = $compareOnly ? 1 : self::DECIDING_ATTEMPTS;
        $timeout = $compareOnly ? $this->compareTimeout : $this->timeout;

        for ($attempt = 1;; $attempt++) {
            try {
                $request = ($this->serviceIdentity)(new Request(
                    'POST',
                    rtrim($this->connectionUrl, '/') . self::PATH,
                    [
                        'Content-Type' => 'application/json',
                        'User-Agent' => $this->userAgent,
                        'X-Subject-Token' => 'Bearer ' . $subject,
                    ],
                    $body,
                ));
                // A redirect would carry both credentials to another location.
                $response = (new GuzzleClient())->send($request, [
                    'http_errors' => false,
                    'allow_redirects' => false,
                    'connect_timeout' => $timeout,
                    'timeout' => $timeout,
                ]);
            } catch (GuzzleException | RuntimeException $e) {
                // No answer, or the ServiceAccount token file of this service cannot be read.
                if ($attempt < $attempts) {
                    continue;
                }
                $this->logger->warning('Authorization check call failed.', ['reason' => $e::class]);
                throw new AuthzUnavailableException();
            }

            if ($response->getStatusCode() !== 503 || $attempt >= $attempts) {
                return $response;
            }
        }
    }

    /**
     * @return list<AuthzDecision>
     */
    private function parse(ResponseInterface $response, int $expected, bool $compareOnly): array
    {
        $status = $response->getStatusCode();
        $data = json_decode((string) $response->getBody(), true);
        $data = is_array($data) ? $data : [];

        if ($status !== 200) {
            $code = is_string($data['code'] ?? null) ? $data['code'] : null;
            if ($status === 401 && $code === self::SUBJECT_INVALID_CODE) {
                throw new AuthzSubjectInvalidException();
            }
            // Status and code only: the body may echo a credential.
            $this->logger->warning('Authorization check was refused.', ['status' => $status, 'code' => $code]);
            throw new AuthzUnavailableException();
        }

        $results = $data['results'] ?? null;
        // An answer which is for comparison only must not decide.
        $decides = ($data['enforced'] ?? null) === true;
        if (!is_array($results) || !array_is_list($results) || count($results) !== $expected
            || (!$compareOnly && !$decides)
        ) {
            $this->unusableAnswer();
        }

        $decisions = [];
        foreach ($results as $result) {
            $action = is_array($result) ? ($result['action'] ?? null) : null;
            $decision = is_array($result) ? ($result['decision'] ?? null) : null;
            if (!is_string($action) || ($decision !== 'allow' && $decision !== 'deny')) {
                $this->unusableAnswer();
            }
            $deniedBy = $result['deniedBy'] ?? null;
            $decisions[] = new AuthzDecision($action, $decision === 'allow', is_string($deniedBy) ? $deniedBy : null);
        }

        return $decisions;
    }

    private function unusableAnswer(): never
    {
        $this->logger->warning('Authorization check returned an unusable response.');
        throw new AuthzUnavailableException();
    }
}
