<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\Authz;

use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Exception\GuzzleException;
use GuzzleHttp\Psr7\Request;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionStorageApiToken;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTokenFactory;
use Keboola\ApiBundle\Security\StorageApiToken\PodIdentity;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\Authz\AuthzDecision;
use Keboola\PermissionChecker\Exception\AuthzComparisonSkippedException;
use Keboola\PermissionChecker\Exception\AuthzSubjectInvalidException;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use Psr\Http\Message\ResponseInterface;
use Psr\Log\LoggerInterface;
use RuntimeException;
use SensitiveParameter;
use Symfony\Component\HttpFoundation\Request as IncomingRequest;
use Symfony\Component\HttpFoundation\RequestStack;
use Symfony\Component\HttpKernel\Exception\HttpException;
use Throwable;
use WeakMap;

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
    /** Seconds. curl counts in milliseconds and reads zero as no limit, so less than this is no time at all. */
    private const SHORTEST_TIMEOUT = 0.005;

    /**
     * Time the comparisons of an incoming request have taken and whether their end has been recorded.
     *
     * @var WeakMap<IncomingRequest, array{spent: float, reported: bool}>
     */
    private WeakMap $comparisons;

    public function __construct(
        private readonly string $connectionUrl,
        private readonly RequestAuthenticatorInterface $serviceIdentity,
        private readonly RequestStack $requestStack,
        private readonly string $userAgent,
        private readonly float $timeout,
        private readonly float $compareTimeout,
        private readonly LoggerInterface $logger,
    ) {
        $this->comparisons = new WeakMap();
    }

    /**
     * All comparisons of one incoming request share `$compareTimeout`: a comparison must not be what makes the
     * request slow.
     */
    public function check(BaseStorageApiToken $token, array $checks, bool $compareOnly): array
    {
        $subject = $token instanceof StorageApiToken ? $this->subjectOf($token, $compareOnly) : null;
        $request = $this->requestStack->getMainRequest();
        // The address of a request which carries a received assertion is not the one of the user.
        $isReceivedAssertion = $token instanceof AssertionStorageApiToken && $token->holdsReceivedAssertion();
        $clientIp = $isReceivedAssertion ? null : $request?->getClientIp();
        $projectId = (int) $token->getProjectId();
        if ($subject === null || PodIdentity::isPodToken($subject) || $request === null || $projectId <= 0
            || (!$isReceivedAssertion && $clientIp === null)
        ) {
            $this->logger->warning('Authorization cannot be checked for this request.', [
                'hasCredential' => $subject !== null,
                'hasRequest' => $request !== null,
                'hasClientIp' => $clientIp !== null,
                'projectId' => $projectId,
            ]);
            throw new AuthzUnavailableException();
        }

        $body = json_encode([
            'projectId' => $projectId,
            ...($clientIp === null ? [] : ['clientIp' => $clientIp]),
            'checks' => array_map(static fn(AuthzCheck $check) => $check->toArray(), $checks),
        ], JSON_THROW_ON_ERROR);

        $response = $compareOnly
            ? $this->sendForComparison($request, $projectId, $subject, $body)
            : $this->send($subject, $body, self::DECIDING_ATTEMPTS, $this->timeout);

        return $this->parse($response, count($checks), $compareOnly);
    }

    /**
     * A comparison works with the assertion as it is. When the answer decides, an assertion near its end is
     * renewed first, and a renewal which fails means no decision, never a refusal of the action.
     */
    private function subjectOf(StorageApiToken $token, bool $compareOnly): ?string
    {
        try {
            return $token->getAuthzSubject(!$compareOnly);
        } catch (Throwable $e) {
            $this->logger->warning('The assertion for the authorization check cannot be renewed.', [
                'reason' => $e::class,
            ]);
            if ($e instanceof HttpException && $e->getStatusCode() === 401) {
                throw new AuthzSubjectInvalidException();
            }
            throw new AuthzUnavailableException();
        }
    }

    private function sendForComparison(
        IncomingRequest $incoming,
        int $projectId,
        #[SensitiveParameter]
        string $subject,
        string $body,
    ): ResponseInterface {
        $comparisons = $this->comparisons[$incoming] ?? ['spent' => 0.0, 'reported' => false];
        $timeLeft = $this->compareTimeout - $comparisons['spent'];
        if ($timeLeft < self::SHORTEST_TIMEOUT) {
            if (!$comparisons['reported']) {
                $this->comparisons[$incoming] = ['reported' => true] + $comparisons;
                $this->logger->warning('No time is left to compare authorization checks of this request.', [
                    'projectId' => $projectId,
                ]);
            }
            throw new AuthzComparisonSkippedException();
        }

        $startedAt = hrtime(true);
        try {
            return $this->send($subject, $body, 1, $timeLeft);
        } finally {
            $comparisons['spent'] += (hrtime(true) - $startedAt) / 1e9;
            $this->comparisons[$incoming] = $comparisons;
        }
    }

    private function send(
        #[SensitiveParameter]
        string $subject,
        string $body,
        int $attempts,
        float $timeout,
    ): ResponseInterface {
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
            $this->logger->warning('Authorization check was refused.', [
                'status' => $status,
                'code' => preg_match(AssertionTokenFactory::ERROR_CODE_PATTERN, (string) $code) === 1 ? $code : null,
            ]);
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
            // What the answer names is compared with the question by the PermissionChecker.
            $branchId = $result['branchId'] ?? null;
            $componentId = $result['componentId'] ?? null;
            if (($branchId !== null && !is_int($branchId) && !is_string($branchId))
                || ($componentId !== null && !is_string($componentId))
            ) {
                $this->unusableAnswer();
            }
            $deniedBy = $result['deniedBy'] ?? null;
            $decisions[] = new AuthzDecision(
                $action,
                $decision === 'allow',
                is_string($deniedBy) ? $deniedBy : null,
                $branchId,
                $componentId,
            );
        }

        return $decisions;
    }

    private function unusableAnswer(): never
    {
        $this->logger->warning('Authorization check returned an unusable response.');
        throw new AuthzUnavailableException();
    }
}
