<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Exception\ConnectException;
use GuzzleHttp\Exception\GuzzleException;
use GuzzleHttp\Psr7\Request;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Psr\Http\Message\ResponseInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\LogLevel;
use Retry\BackOff\ExponentialBackOffPolicy;
use Retry\Policy\CallableRetryPolicy;
use Retry\RetryProxy;
use RuntimeException;
use SensitiveParameter;
use Throwable;

/**
 * The exchange over plain HTTP: `keboola/kbc-manage-api-php-client` has no method for it.
 */
final class HttpAssertionExchanger implements AssertionExchangerInterface
{
    private const PATH = '/manage/internal/auth-bridge/assertions/exchange';
    private const RETRY_INITIAL_INTERVAL_MS = 1000;
    private const CALLER_REFUSAL_STATUSES = [400, 401, 403];

    public function __construct(
        private readonly string $connectionUrl,
        private readonly RequestAuthenticatorInterface $serviceIdentity,
        private readonly string $userAgent,
        private readonly int $backoffMaxTries,
        private readonly int $timeout,
        private readonly LoggerInterface $logger,
    ) {
    }

    public function exchange(
        ?int $projectId,
        #[SensitiveParameter]
        string $subjectToken,
        string $purpose,
        ?string $clientIp,
    ): ExchangedAssertion {
        try {
            $response = $this->createRetryProxy()->call(
                fn() => $this->send($projectId, $subjectToken, $purpose, $clientIp),
            );
        } catch (AssertionExchangeException $e) {
            // Status only: the headers hold credentials and the body may echo them.
            // A caller with a bad credential gets 400, 401 or 403, which needs no operator.
            $this->logger->log(
                in_array($e->status, self::CALLER_REFUSAL_STATUSES, true) ? LogLevel::INFO : LogLevel::WARNING,
                'Assertion exchange was refused.',
                ['status' => $e->status],
            );
            throw $e;
        } catch (GuzzleException | RuntimeException $e) {
            // Connection failure or an unreadable ServiceAccount token file.
            $this->logger->warning('Assertion exchange call failed.', ['reason' => $e::class]);
            // Not chained: a Guzzle exception holds the request, and the request holds the credentials.
            throw new AssertionExchangeException(
                sprintf('Assertion exchange call failed: %s: %s', $e::class, $e->getMessage()),
            );
        }
        assert($response instanceof ResponseInterface);

        return $this->parse($response, $projectId);
    }

    private function send(
        ?int $projectId,
        #[SensitiveParameter]
        string $subjectToken,
        string $purpose,
        ?string $clientIp,
    ): ResponseInterface {
        $headers = [
            'Content-Type' => 'application/json',
            'User-Agent' => $this->userAgent,
            'X-Subject-Token' => 'Bearer ' . $subjectToken,
        ];
        if ($clientIp !== null) {
            $headers[AssertionTransport::CLIENT_IP_HEADER] = $clientIp;
        }
        $body = ['purpose' => $purpose];
        if ($projectId !== null) {
            $body['projectId'] = $projectId;
        }

        $request = ($this->serviceIdentity)(new Request(
            'POST',
            rtrim($this->connectionUrl, '/') . self::PATH,
            $headers,
            json_encode($body, JSON_THROW_ON_ERROR),
        ));

        // A redirect would carry X-Subject-Token and the service identity to another location.
        $response = (new GuzzleClient())->send($request, [
            'http_errors' => false,
            'allow_redirects' => false,
            'connect_timeout' => $this->timeout,
            'timeout' => $this->timeout,
        ]);

        $status = $response->getStatusCode();
        if ($status !== 200) {
            $data = json_decode((string) $response->getBody(), true);
            $stringCode = is_array($data) && is_string($data['code'] ?? null) ? $data['code'] : null;
            throw new AssertionExchangeException('Assertion exchange was refused.', $status, $stringCode);
        }

        return $response;
    }

    private function parse(ResponseInterface $response, ?int $requestedProjectId): ExchangedAssertion
    {
        $data = json_decode((string) $response->getBody(), true);
        $data = is_array($data) ? $data : [];
        $assertion = $data['access_token'] ?? null;
        $expiresIn = $data['expires_in'] ?? null;
        $projectId = $data['projectId'] ?? null;
        $tokenDetail = $data['tokenDetail'] ?? null;
        $owner = is_array($tokenDetail) ? ($tokenDetail['owner'] ?? null) : null;
        $ownerId = is_array($owner) ? ($owner['id'] ?? null) : null;

        if (!is_string($assertion)
            || !AssertionTransport::isAssertion($assertion)
            || !is_int($expiresIn) || $expiresIn <= 0
            || !is_int($projectId) || $projectId <= 0
            || ($requestedProjectId !== null && $projectId !== $requestedProjectId)
            || !is_array($tokenDetail)
            || !is_scalar($ownerId) || (string) $ownerId !== (string) $projectId
        ) {
            $this->logger->warning('Assertion exchange returned an unusable response.');
            throw new AssertionExchangeException('Assertion exchange returned an unusable response.');
        }
        assert($assertion !== '');

        // No service acting with an assertion may hold a Storage token value (D100).
        unset($tokenDetail['token']);

        return new ExchangedAssertion($assertion, $expiresIn, $projectId, $tokenDetail);
    }

    private function createRetryProxy(): RetryProxy
    {
        // 503 is Connection's maintenance answer and is surfaced at once.
        return new RetryProxy(
            new CallableRetryPolicy(
                static fn(Throwable $e): bool => $e instanceof ConnectException
                    || ($e instanceof AssertionExchangeException && $e->status >= 500 && $e->status !== 503),
                $this->backoffMaxTries + 1,
            ),
            new ExponentialBackOffPolicy(self::RETRY_INITIAL_INTERVAL_MS),
            $this->logger,
        );
    }
}
