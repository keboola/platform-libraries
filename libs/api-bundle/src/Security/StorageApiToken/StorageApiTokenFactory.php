<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken;

use JsonException;
use Keboola\ApiBundle\Attribute\StorageApiTokenAuth;
use Keboola\ApiBundle\Exception\ContextualAuthenticationException;
use Keboola\ApiBundle\Exception\StorageMaintenanceAuthenticationException;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionCredential;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\HiddenSecret;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\RefusedAuthentication;
use Keboola\ApiBundle\StorageApiClient\StorageClientRequestFactory;
use Keboola\ManageApi\Client as ManageApiClient;
use Keboola\ManageApi\ClientException as ManageApiClientException;
use Keboola\ManageApi\MaintenanceException;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApi\Exception as StorageApiException;
use Keboola\StorageApi\MaintenanceException as StorageApiMaintenanceException;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Psr\Log\LoggerInterface;
use Retry\BackOff\ExponentialBackOffPolicy;
use Retry\Policy\CallableRetryPolicy;
use Retry\RetryProxy;
use RuntimeException;
use SensitiveParameter;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Security\Core\Exception\CustomUserMessageAuthenticationException;
use Throwable;

/**
 * Builds a {@see StorageApiToken}. Tokens whose value is a Storage credential (legacy
 * `X-StorageApi-Token` or an OAuth bearer token) are verified directly against Storage API
 * ({@see self::createFromValue()}). Connection programmatic tokens (kbc_at_* / kbc_pat_*) are
 * exchanged through Manage API's auth-bridge resolver ({@see ManageApiClient::resolveStorageToken()}),
 * which returns the legacy Storage token together with its full token detail (the same payload as
 * GET /v2/storage/tokens/verify), so no follow-up Storage verification call is needed
 * ({@see self::exchangeFromProgrammaticToken()}). On routes that opt in via
 * {@see StorageApiTokenAuth::$passOnBearer}, programmatic bearers are instead verified directly
 * against Storage's tokens/verify with the bearer scheme and the project header
 * ({@see self::verifyPassOnBearer()}).
 *
 * The resolver client authenticates with the service's projected Kubernetes ServiceAccount JWT
 * (read per request, so kubelet-rotated tokens are picked up).
 */
class StorageApiTokenFactory
{
    private const PROJECT_ID_HEADER = 'X-KBC-ProjectId';
    private const STORAGE_MAINTENANCE_CODES = ['manage.project.disabled'];

    /**
     * Connection's refusal on the auth-bridge resolve of an identity that acts through custom roles only, when
     * the calling service does not hold the scope for the token of the role. Its verify of a passed-on bearer
     * makes no such check. The code is passed on as the error code of the response; the message is fixed
     * here so the upstream response body is never echoed.
     */
    private const ROLE_TOKEN_SCOPE_REQUIRED_CODE = 'manage.authBridge.roleTokenScopeRequired';
    private const ROLE_TOKEN_SCOPE_REQUIRED_MESSAGE
        = 'The identity acts through custom roles and has no Storage token to resolve for this service.';

    private const PROJECT_REQUIRED_CODE = 'manage.assertion.projectRequired';

    private const RETRY_INITIAL_INTERVAL_MS = 1000;

    /**
     * The verify answer names the kind of a pod identity here and has no such field for any other caller. A
     * pod acts with less than the person or the job behind it, which a service reading the token detail does
     * not see, so it is refused.
     */
    public const PRINCIPAL_KIND_FIELD = 'principalKind';
    public const APP_POD_KIND = 'appPod';
    public const JOB_PLATFORM_POD_KIND = 'jobPlatformPod';
    private const POD_REFUSED_CODE = 'auth.podIdentityRefused';

    /**
     * @param ?ClientOptions $authClientOptions Overrides merged on top of the factory's base options
     *     for token verification only, so authentication can be tuned separately from the
     *     controller-facing Storage client. Wired from `keboola_api.auth.client_options`.
     */
    public function __construct(
        private readonly StorageClientRequestFactory $clientFactory,
        private readonly ManageApiClient $resolverClient,
        private readonly LoggerInterface $logger,
        private readonly ?ClientOptions $authClientOptions = null,
    ) {
    }

    /**
     * Verifies a token whose value is itself a Storage credential against Storage API and types the
     * resulting {@see StorageApiToken} with $authType ({@see AuthType::STORAGE_TOKEN} for a legacy
     * `X-StorageApi-Token`, {@see AuthType::BEARER} for an OAuth bearer token, so it is later sent
     * with the matching scheme). 4xx Storage errors are surfaced to the caller. A Storage 503 whose body
     * carries a maintenance code (a disabled project) is surfaced at once as
     * {@see StorageMaintenanceAuthenticationException}. The auth Storage client does not retry 503
     * (`retryOnMaintenance: false`), so any other 503 is retried here through {@see RetryProxy} with
     * the client's exponential backoff and rethrown when retries run out. Other errors bubble up unchanged.
     * Programmatic tokens never reach this — their detail comes from the resolver
     * ({@see self::exchangeFromProgrammaticToken()}).
     */
    public function createFromValue(
        Request $request,
        #[SensitiveParameter]
        string $token,
        AuthType $authType,
        bool $acceptJobPlatformPod = false,
    ): StorageApiToken {
        CredentialBytes::assertSendable($token);
        $storageApiClient = $this->clientFactory
            ->createClientWrapper($token, $authType, $request, $this->authClientOptions)
            ->getBasicClient();

        /** @var array<mixed> $tokenInfo */
        $tokenInfo = $this->callVerify(static fn() => $storageApiClient->verifyToken(), $acceptJobPlatformPod);
        // Of the pods only the platform pod of a job gets this far.
        if (array_key_exists(self::PRINCIPAL_KIND_FIELD, $tokenInfo)) {
            $this->assertProjectHeaderNames($request, $tokenInfo);
        }

        return new StorageApiToken($tokenInfo, $storageApiClient->getTokenString(), $authType);
    }

    /**
     * The bearer pass-on auth way (per-route opt-in via {@see StorageApiTokenAuth::$passOnBearer}):
     * verifies a Connection programmatic bearer token (`kbc_at_*` / `kbc_pat_*`) directly against
     * Storage's `GET /v2/storage/tokens/verify` — no auth-bridge exchange — sending the bearer as
     * `Authorization: Bearer …` plus the request's `X-KBC-ProjectId` header, so Connection can
     * verify the calling credential and authorize it in that project's context
     * (keboola/connection#10101). The resolved {@see StorageApiToken} keeps the bearer itself as
     * its value with {@see AuthType::BEARER} (never re-sent as `X-StorageApi-Token`), records the
     * verified project id, and carries the full verified token detail (incl. `callingCredential`).
     * Error mapping is identical to {@see self::createFromValue()}.
     */
    public function verifyPassOnBearer(
        Request $request,
        #[SensitiveParameter]
        string $bearerToken,
        bool $acceptJobPlatformPod = false,
    ): StorageApiToken {
        CredentialBytes::assertSendable($bearerToken);
        $projectId = $this->extractProjectId($request);

        $storageApiClient = $this->clientFactory
            ->createClientWrapper($bearerToken, AuthType::BEARER, $request, $this->authClientOptions)
            ->getBasicClient();

        /** @var array<mixed> $tokenInfo */
        $tokenInfo = $this->callVerify(
            static fn() => (array) $storageApiClient->apiGet('tokens/verify', null, [
                'headers' => [self::PROJECT_ID_HEADER => (string) $projectId],
            ]),
            $acceptJobPlatformPod,
        );

        $this->assertVerifiedInProject($tokenInfo, $projectId);

        return new StorageApiToken($tokenInfo, $bearerToken, AuthType::BEARER, $projectId);
    }

    /**
     * Verifies the token of a pod at Storage without judging the pod: the caller decides by
     * {@see self::PRINCIPAL_KIND_FIELD} of the token detail. No failure carries the exception of the HTTP
     * client, whose request holds the token.
     */
    public function verifyPodToken(
        Request $request,
        #[SensitiveParameter]
        string $podToken,
    ): StorageApiToken {
        CredentialBytes::assertSendable($podToken);
        $tokenInfo = $this->verifyUnchained(
            fn(): array => (array) $this->clientFactory
                ->createClientWrapper($podToken, AuthType::BEARER, $request, $this->authClientOptions)
                ->getBasicClient()
                ->verifyToken(),
            false,
            'The token of a pod could not be verified.',
        );

        return new StorageApiToken($tokenInfo, $podToken, AuthType::BEARER);
    }

    /**
     * Verifies an assertion received from another service against Storage's tokens/verify, with this
     * service's own identity. No failure carries the exception of the HTTP client, whose request holds the
     * assertion.
     *
     * @return array<mixed> the token detail
     */
    public function verifyAssertion(Request $request, AssertionCredential $credential): array
    {
        // The answer under an assertion does not name the kind of a pod, so one which does is refused.
        $tokenInfo = $this->verifyUnchained(
            fn(): array => (array) $this->clientFactory
                ->createAssertionClientWrapper($credential, $request, $this->authClientOptions)
                ->getBasicClient()
                ->apiGet('tokens/verify'),
            true,
            'The assertion could not be verified.',
        );
        $this->assertVerifiedInProject($tokenInfo, $credential->projectId);
        // No service acting with an assertion may hold a Storage token value.
        unset($tokenInfo['token']);

        return $tokenInfo;
    }

    /**
     * @param callable(): mixed $verifyCall
     * @return array<mixed>
     */
    private function verifyUnchained(callable $verifyCall, bool $refusePod, string $logMessage): array
    {
        try {
            return $this->callVerify($verifyCall, false, $refusePod);
        } catch (CustomUserMessageAuthenticationException $e) {
            throw RefusedAuthentication::of($e)->toException();
        } catch (StorageApiException $e) {
            $this->logger->warning($logMessage, ['reason' => $e::class, 'status' => $e->getCode()]);
            if ($e instanceof StorageApiMaintenanceException) {
                throw new StorageMaintenanceAuthenticationException(
                    'Token verification is temporarily unavailable.',
                    null,
                    $e->getRetryAfter(),
                );
            }
        } catch (RuntimeException | JsonException $e) {
            // No answer, an unreadable one, or the ServiceAccount token file of this service cannot be read.
            $this->logger->warning($logMessage, ['reason' => $e::class]);
        }

        throw new CustomUserMessageAuthenticationException(
            'Token verification is temporarily unavailable.',
            [],
            Response::HTTP_BAD_GATEWAY,
        );
    }

    /**
     * A token which carries its own project needs no project header, but a header which is sent has to name
     * that project.
     *
     * @param array<mixed> $tokenInfo
     */
    public function assertProjectHeaderNames(Request $request, array $tokenInfo): void
    {
        if ((string) $request->headers->get(self::PROJECT_ID_HEADER) === '') {
            return;
        }
        $this->assertVerifiedInProject($tokenInfo, $this->extractProjectId($request));
    }

    /**
     * @param array<mixed> $tokenInfo
     */
    private function assertVerifiedInProject(array $tokenInfo, int $projectId): void
    {
        // Fail closed: the project from the header must match the project the bearer was actually
        // verified in (owner.id of the token detail). A mismatch (or a missing owner.id) means
        // Connection resolved the bearer in another project — an older deploy without
        // keboola/connection#10101, a bug, or a token type that ignores the header — and authorizing
        // in the header's project with another project's detail would be a cross-project mix-up.
        $owner = $tokenInfo['owner'] ?? null;
        $verifiedOwnerId = is_array($owner) ? ($owner['id'] ?? null) : null;
        if (!is_scalar($verifiedOwnerId) || (string) $verifiedOwnerId !== (string) $projectId) {
            throw new CustomUserMessageAuthenticationException(
                'Authentication token is not allowed to access the project.',
                [],
                Response::HTTP_FORBIDDEN,
            );
        }
    }

    /**
     * Runs one token-verification call through the 503 retry proxy and maps Storage errors to
     * authentication exceptions, shared by {@see self::createFromValue()} and
     * {@see self::verifyPassOnBearer()}. 401/403 get fixed messages (the same texts as the exchange
     * path in {@see self::mapExchangeError()}) so no upstream verify text is echoed to the client;
     * other 4xx keep Storage's message. A pod identity is refused, see {@see self::refusePod()}.
     *
     * @param callable(): mixed $verifyCall
     * @return array<mixed>
     */
    private function callVerify(callable $verifyCall, bool $acceptJobPlatformPod, bool $refusePod = true): array
    {
        try {
            /** @var array<mixed> $tokenInfo */
            $tokenInfo = $this->createServiceUnavailableRetryProxy()->call($verifyCall);
            if ($refusePod) {
                $this->refusePod($tokenInfo, $acceptJobPlatformPod);
            }

            return $tokenInfo;
        } catch (StorageApiMaintenanceException $e) {
            if (self::isStorageMaintenance($e)) {
                throw $this->createStorageMaintenanceException($e);
            }
            throw $e;
        } catch (ClientException $e) {
            if ($e->getCode() === Response::HTTP_FORBIDDEN
                && $e->getStringCode() === self::ROLE_TOKEN_SCOPE_REQUIRED_CODE
            ) {
                // Same refusal as on the exchange path ({@see self::mapExchangeError()}): the identity
                // acts through custom roles only and the service does not hold the scope for the role's
                // Storage token. Forwarded with a fixed message and a stable errorCode - Storage's raw
                // response body is never echoed.
                throw new ContextualAuthenticationException(
                    self::ROLE_TOKEN_SCOPE_REQUIRED_MESSAGE,
                    Response::HTTP_FORBIDDEN,
                    ['errorCode' => self::ROLE_TOKEN_SCOPE_REQUIRED_CODE],
                    $e,
                );
            }
            if ($e->getCode() >= 400 && $e->getCode() < 500) {
                $message = match ($e->getCode()) {
                    Response::HTTP_UNAUTHORIZED => 'Invalid authentication token.',
                    Response::HTTP_FORBIDDEN => 'Authentication token is not allowed to access the project.',
                    default => $e->getMessage(),
                };
                throw new CustomUserMessageAuthenticationException($message, [], $e->getCode(), $e);
            }
            throw $e;
        }
    }

    /**
     * Only a route which opts in takes a pod, and only the platform containers of a job. Any other value of
     * the field, a new kind included, is refused.
     *
     * @param array<mixed> $tokenInfo
     */
    private function refusePod(array $tokenInfo, bool $acceptJobPlatformPod): void
    {
        if (!array_key_exists(self::PRINCIPAL_KIND_FIELD, $tokenInfo)) {
            return;
        }
        if ($acceptJobPlatformPod && $tokenInfo[self::PRINCIPAL_KIND_FIELD] === self::JOB_PLATFORM_POD_KIND) {
            return;
        }

        throw self::createPodRefusal();
    }

    public static function createPodRefusal(): ContextualAuthenticationException
    {
        return new ContextualAuthenticationException(
            'A pod identity is not allowed to use this route.',
            Response::HTTP_FORBIDDEN,
            ['errorCode' => self::POD_REFUSED_CODE],
        );
    }

    private function createServiceUnavailableRetryProxy(): RetryProxy
    {
        return new RetryProxy(
            new CallableRetryPolicy(
                static fn(Throwable $e): bool => $e instanceof StorageApiMaintenanceException
                    && !self::isStorageMaintenance($e),
                ($this->authClientOptions?->getBackoffMaxTries() ?? 0) + 1,
            ),
            new ExponentialBackOffPolicy(self::RETRY_INITIAL_INTERVAL_MS),
            $this->logger,
        );
    }

    private static function isStorageMaintenance(StorageApiMaintenanceException $e): bool
    {
        $params = $e->getContextParams();

        return is_array($params) && in_array($params['code'] ?? null, self::STORAGE_MAINTENANCE_CODES, true);
    }

    private function createStorageMaintenanceException(
        StorageApiMaintenanceException $e,
    ): StorageMaintenanceAuthenticationException {
        $params = (array) $e->getContextParams();
        $message = is_string($params['error'] ?? null) ? $params['error'] : (string) $e->getMessage();

        $this->logger->warning('Storage token verification unavailable: Storage API is in maintenance.', [
            'reason' => $e->getMessage(),
            'code' => $params['code'] ?? null,
            'retryAfter' => $e->getRetryAfter(),
        ]);

        return new StorageMaintenanceAuthenticationException($message, $e, $e->getRetryAfter());
    }

    /**
     * Resolves a programmatic token to a legacy Storage token via Manage API. The resolver
     * response carries the full token detail (same payload as Storage's tokens/verify), so the
     * {@see StorageApiToken} is built directly from it without a second Storage API call.
     * Resolver failures are translated to authentication exceptions whose HTTP code is surfaced to
     * the client; error messages are fixed and never echo the Connection/Manage response body,
     * which could otherwise leak subject-token or storage-token material.
     */
    public function exchangeFromProgrammaticToken(
        Request $request,
        #[SensitiveParameter]
        string $subjectToken,
    ): StorageApiToken {
        CredentialBytes::assertSendable($subjectToken);
        $projectId = $this->extractProjectId($request);

        try {
            // Treated as untyped here on purpose: this is an HTTP boundary, so the response shape
            // is validated below rather than trusted from the client's declared return type.
            /** @var array<string, mixed> $resolved */
            $resolved = $this->resolverClient->resolveStorageToken($projectId, $subjectToken);
        } catch (MaintenanceException $e) {
            // Connection is in maintenance. Surface it as 503 (must be caught before the generic
            // ManageApiClientException - MaintenanceException is a subclass) so the client can retry
            // instead of treating it as a generic upstream failure.
            $this->logger->warning('Storage token exchange unavailable: Connection is in maintenance.', [
                'projectId' => $projectId,
                'retryAfter' => $e->getRetryAfter(),
            ]);
            throw new CustomUserMessageAuthenticationException(
                'Token exchange is temporarily unavailable.',
                [],
                Response::HTTP_SERVICE_UNAVAILABLE,
                $e,
            );
        } catch (ManageApiClientException $e) {
            $mapped = $this->mapExchangeError($e->getCode(), $e->getStringCode(), $e);
            // 5xx / unexpected statuses are our-side incidents (deploy / identity / Connection
            // outage). Log them for diagnosis, but never the Manage response body - it may carry
            // subject- or storage-token material.
            if ($mapped->getCode() >= Response::HTTP_INTERNAL_SERVER_ERROR) {
                $this->logger->warning('Storage token exchange failed: resolver returned an unexpected status.', [
                    'projectId' => $projectId,
                    'resolverStatus' => $e->getCode(),
                ]);
            }
            throw $mapped;
        } catch (RuntimeException $e) {
            // Guzzle ConnectException or the ServiceAccount token file being
            // missing/unreadable/empty - a deployment/identity problem on our side. The message is
            // a network/file error and carries no token material, so it is safe to log.
            $this->logger->warning('Storage token exchange unavailable: resolver call failed.', [
                'projectId' => $projectId,
                'reason' => $e->getMessage(),
            ]);
            throw new CustomUserMessageAuthenticationException(
                'Token exchange is temporarily unavailable.',
                [],
                Response::HTTP_BAD_GATEWAY,
                $e,
            );
        }

        $storageToken = $resolved['storageToken'] ?? null;
        $tokenDetail = $resolved['tokenDetail'] ?? null;
        if (!is_string($storageToken) || $storageToken === '' || !is_array($tokenDetail) || $tokenDetail === []) {
            // Never log $resolved itself - it may contain a storageToken value. A missing
            // tokenDetail also means a Connection deploy that predates the detail-enriched
            // resolver response (keboola/connection#7604) - an our-side incident either way.
            $this->logger->warning(
                'Storage token exchange failed: resolver response did not contain'
                . ' a storage token and its detail.',
                ['projectId' => $projectId],
            );
            throw new CustomUserMessageAuthenticationException(
                'Token exchange is temporarily unavailable.',
                [],
                Response::HTTP_BAD_GATEWAY,
            );
        }

        // The exchange resolves the programmatic token to a legacy Storage token.
        assert($subjectToken !== '');

        return new StorageApiToken(
            $tokenDetail,
            $storageToken,
            AuthType::STORAGE_TOKEN,
            receivedCredential: new HiddenSecret($subjectToken),
        );
    }

    public function extractProjectId(Request $request): int
    {
        $rawProjectId = $request->headers->get(self::PROJECT_ID_HEADER);
        // FILTER_VALIDATE_INT rejects non-numeric input, values outside the int range (no silent
        // wrap-around past PHP_INT_MAX) and - via min_range - zero/negative ids.
        $projectId = $rawProjectId === null
            ? false
            : filter_var($rawProjectId, FILTER_VALIDATE_INT, ['options' => ['min_range' => 1]]);
        if ($projectId === false) {
            throw new CustomUserMessageAuthenticationException(
                sprintf('Missing or invalid "%s" header required for programmatic tokens.', self::PROJECT_ID_HEADER),
                [],
                Response::HTTP_BAD_REQUEST,
            );
        }

        return $projectId;
    }

    /**
     * Turns a refused token or assertion exchange into the response for the client. The messages are
     * fixed, so the Connection response body is never echoed.
     *
     * @param bool $forAssertion whether an assertion was asked for: only that exchange names a missing project and
     *     passes a 503 on, every other failure which is not the caller's is a 502
     */
    public function mapExchangeError(
        int $status,
        ?string $stringCode,
        Throwable $e,
        bool $forAssertion = false,
    ): CustomUserMessageAuthenticationException {
        return match ($status) {
            Response::HTTP_BAD_REQUEST => $forAssertion && $stringCode === self::PROJECT_REQUIRED_CODE
                ? new ContextualAuthenticationException(
                    'The credential is not bound to one project: send the "X-KBC-ProjectId" header.',
                    Response::HTTP_BAD_REQUEST,
                    ['errorCode' => self::PROJECT_REQUIRED_CODE],
                    $e,
                )
                : new CustomUserMessageAuthenticationException(
                    'Invalid token exchange request.',
                    [],
                    Response::HTTP_BAD_REQUEST,
                    $e,
                ),
            Response::HTTP_UNAUTHORIZED => new CustomUserMessageAuthenticationException(
                'Invalid authentication token.',
                [],
                Response::HTTP_UNAUTHORIZED,
                $e,
            ),
            Response::HTTP_FORBIDDEN => $stringCode === self::ROLE_TOKEN_SCOPE_REQUIRED_CODE
                ? new ContextualAuthenticationException(
                    self::ROLE_TOKEN_SCOPE_REQUIRED_MESSAGE,
                    Response::HTTP_FORBIDDEN,
                    ['errorCode' => self::ROLE_TOKEN_SCOPE_REQUIRED_CODE],
                    $e,
                )
                : new CustomUserMessageAuthenticationException(
                    'Authentication token is not allowed to access the project.',
                    [],
                    Response::HTTP_FORBIDDEN,
                    $e,
                ),
            // 503 is Connection's maintenance answer, which the client can retry.
            default => new CustomUserMessageAuthenticationException(
                'Token exchange is temporarily unavailable.',
                [],
                $forAssertion && $status === Response::HTTP_SERVICE_UNAVAILABLE
                    ? Response::HTTP_SERVICE_UNAVAILABLE
                    : Response::HTTP_BAD_GATEWAY,
                $e,
            ),
        };
    }
}
