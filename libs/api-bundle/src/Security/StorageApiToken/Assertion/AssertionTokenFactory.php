<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use Closure;
use Keboola\ApiBundle\Exception\StorageMaintenanceAuthenticationException;
use Keboola\ApiBundle\Security\ApplicationToken\ApplicationToken;
use Keboola\ApiBundle\Security\ApplicationToken\ApplicationTokenAuthenticator;
use Keboola\ApiBundle\Security\ApplicationToken\ManageApiClientFactory;
use Keboola\ApiBundle\Security\StorageApiToken\RequestToken;
use Keboola\ApiBundle\Security\StorageApiToken\RequestTokenType;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenFactory;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\ManageApi\ClientException as ManageApiClientException;
use Keboola\ManageApi\MaintenanceException;
use Keboola\StorageApi\Exception as StorageApiException;
use Keboola\StorageApi\MaintenanceException as StorageApiMaintenanceException;
use LogicException;
use Psr\Log\LoggerInterface;
use RuntimeException;
use SensitiveParameter;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Exception\HttpException;
use Symfony\Component\Security\Core\Exception\CustomUserMessageAuthenticationException;
use Throwable;
use WeakMap;

/**
 * Authenticates a request while `keboola_api.assertion_enabled` is on (D100):
 *
 * - a credential from outside the platform is exchanged for an assertion and is not used further,
 * - an assertion sent by another service is verified at Storage, after the sender is checked.
 *
 * The result, success or refusal, is kept per Request object, so one request exchanges once however
 * many auth attributes its controller has.
 */
class AssertionTokenFactory
{
    public const SENDER_SCOPE = 'storage:assertion:act';

    private const PROJECT_ID_HEADER = 'X-KBC-ProjectId';

    /** Anything else in a header value ends up in the exception message of the HTTP library. */
    private const VISIBLE_ASCII_PATTERN = '/^[\x21-\x7E]+$/D';

    /** The `scope` of the assertion of an authority, which is not a purpose an exchange accepts. */
    private const AUTHORITY_SCOPE_PREFIX = 'authority:';

    /** @var WeakMap<Request, AssertionStorageApiToken|RefusedAuthentication> */
    private WeakMap $results;

    /**
     * @param Closure(): int $clock
     */
    public function __construct(
        private readonly AssertionExchangerInterface $exchanger,
        private readonly StorageApiTokenFactory $tokenFactory,
        private readonly ManageApiClientFactory $manageApiClientFactory,
        private readonly RequestAuthenticatorInterface $serviceIdentity,
        private readonly LoggerInterface $logger,
        private readonly ?string $purpose,
        private readonly int $renewBeforeExpiry,
        private readonly Closure $clock,
    ) {
        $this->results = new WeakMap();
    }

    public function getPurpose(): AssertionPurpose
    {
        $purpose = AssertionPurpose::tryFrom((string) $this->purpose);
        if ($purpose === null) {
            throw new LogicException(sprintf(
                'keboola_api.assertion_purpose must be set to one of "%s" while assertion_enabled is on.',
                implode('", "', array_column(AssertionPurpose::cases(), 'value')),
            ));
        }

        return $purpose;
    }

    public function authenticate(Request $request, RequestToken $credential): AssertionStorageApiToken
    {
        if (!isset($this->results[$request])) {
            try {
                $this->results[$request] = $this->createToken($request, $credential);
            } catch (CustomUserMessageAuthenticationException $e) {
                $this->results[$request] = RefusedAuthentication::of($e);
                throw $e;
            }
        }

        $result = $this->results[$request];
        if ($result instanceof RefusedAuthentication) {
            throw $result->toException();
        }

        return $result;
    }

    private function createToken(Request $request, RequestToken $credential): AssertionStorageApiToken
    {
        $token = $credential->token;
        assert($token !== '');
        if (preg_match(self::VISIBLE_ASCII_PATTERN, $token) !== 1) {
            throw new CustomUserMessageAuthenticationException(
                'Invalid authentication token.',
                [],
                Response::HTTP_UNAUTHORIZED,
            );
        }

        if (!AssertionTransport::isAssertion($token)) {
            return $this->exchangeCredential($request, $credential);
        }

        // Exchanging it as a credential would skip the check of the sender.
        if ($credential->type === RequestTokenType::StorageToken) {
            throw new CustomUserMessageAuthenticationException(
                'An assertion is accepted only as "Authorization: Bearer".',
                [],
                Response::HTTP_UNAUTHORIZED,
            );
        }

        return $this->acceptAssertion($request, $token);
    }

    private function exchangeCredential(Request $request, RequestToken $credential): AssertionStorageApiToken
    {
        $subjectToken = $credential->token;
        assert($subjectToken !== '');
        // Without the header Connection takes the project from the credential.
        $projectId = $request->headers->has(self::PROJECT_ID_HEADER)
            ? $this->tokenFactory->extractProjectId($request)
            : null;
        $clientIp = $request->getClientIp();
        $purpose = $this->getPurpose()->value;

        try {
            $exchanged = $this->exchanger->exchange($projectId, $subjectToken, $purpose, $clientIp);
        } catch (AssertionExchangeException $e) {
            throw $this->tokenFactory->mapExchangeError($e->status, $e->stringCode, $e);
        }

        // The service that holds the credential asks again, with the credential.
        $subject = new HiddenSecret($subjectToken);
        $renew = fn(): ExchangedAssertion => $this->renew(
            $exchanged->projectId,
            $subject->reveal(),
            $purpose,
            $clientIp,
        );

        return new AssertionStorageApiToken(
            $exchanged->tokenDetail,
            $this->createCredential(
                $exchanged->assertion,
                $exchanged->expiresIn,
                $exchanged->projectId,
                $clientIp,
                $renew,
            ),
        );
    }

    /**
     * @param non-empty-string $assertion
     */
    private function acceptAssertion(
        Request $request,
        #[SensitiveParameter]
        string $assertion,
    ): AssertionStorageApiToken {
        $this->checkSender($request);
        $projectId = $this->tokenFactory->extractProjectId($request);

        // Trusted only because the sender is checked above.
        $clientIp = filter_var($request->headers->get(AssertionTransport::CLIENT_IP_HEADER), FILTER_VALIDATE_IP);
        $clientIp = is_string($clientIp) ? $clientIp : null;

        ['expiresIn' => $expiresIn, 'purpose' => $purpose] = $this->readClaims($assertion);
        if ($expiresIn === 0) {
            throw new CustomUserMessageAuthenticationException(
                'Invalid authentication token.',
                [],
                Response::HTTP_UNAUTHORIZED,
            );
        }

        // A service further down replaces the assertion itself and repeats its purpose. An assertion
        // that names none cannot be replaced, so it is used until it ends.
        $renew = function (string $current) use ($projectId, $purpose, $clientIp): ExchangedAssertion {
            assert($current !== '' && $purpose !== null);
            return $this->renew($projectId, $current, $purpose, $clientIp);
        };

        // Without a known lifetime the credential is not renewed: nothing is exchanged before Storage
        // has accepted the assertion.
        $unverified = $this->createCredential($assertion, null, $projectId, $clientIp, $renew);
        try {
            $tokenDetail = $this->tokenFactory->verifyAssertion($request, $unverified);
        } catch (CustomUserMessageAuthenticationException $e) {
            // The chain ends in an HTTP client exception whose request carries the assertion.
            throw RefusedAuthentication::of($e)->toException();
        } catch (StorageApiException $e) {
            $this->logger->warning('The assertion could not be verified.', [
                'reason' => $e::class,
                'status' => $e->getCode(),
            ]);
            if ($e instanceof StorageApiMaintenanceException) {
                throw new StorageMaintenanceAuthenticationException(
                    'Token verification is temporarily unavailable.',
                    null,
                    $e->getRetryAfter(),
                );
            }
            throw new CustomUserMessageAuthenticationException(
                'Token verification is temporarily unavailable.',
                [],
                Response::HTTP_BAD_GATEWAY,
            );
        } catch (RuntimeException $e) {
            // The ServiceAccount token of this service cannot be read.
            $this->logger->warning('The assertion could not be verified.', ['reason' => $e->getMessage()]);
            throw new CustomUserMessageAuthenticationException(
                'Token verification is temporarily unavailable.',
                [],
                Response::HTTP_BAD_GATEWAY,
            );
        }

        return new AssertionStorageApiToken($tokenDetail, $this->createCredential(
            $assertion,
            $purpose === null ? null : $expiresIn,
            $projectId,
            $clientIp,
            $renew,
        ));
    }

    /**
     * @param non-empty-string $assertion
     * @param Closure(non-empty-string): ExchangedAssertion $renew
     */
    private function createCredential(
        #[SensitiveParameter]
        string $assertion,
        ?int $expiresIn,
        int $projectId,
        ?string $clientIp,
        Closure $renew,
    ): AssertionCredential {
        return new AssertionCredential(
            $assertion,
            $expiresIn,
            $projectId,
            $clientIp,
            $this->serviceIdentity,
            $renew,
            $this->renewBeforeExpiry,
            $this->clock,
        );
    }

    /**
     * A renewal happens while the request is being handled, outside of the security layer, so its
     * refusal is an HTTP exception.
     *
     * @param non-empty-string $subjectToken
     * @param non-empty-string $purpose
     */
    private function renew(
        int $projectId,
        #[SensitiveParameter]
        string $subjectToken,
        string $purpose,
        ?string $clientIp,
    ): ExchangedAssertion {
        try {
            return $this->exchanger->exchange($projectId, $subjectToken, $purpose, $clientIp);
        } catch (AssertionExchangeException $e) {
            $mapped = $this->tokenFactory->mapExchangeError($e->status, $e->stringCode, $e);
            throw new HttpException($mapped->getCode(), $mapped->getMessage(), $e);
        }
    }

    /**
     * The `exp` and `scope` claims. The signature is not checked here: Storage verifies the assertion, and
     * the values only say when and for what purpose to replace it.
     *
     * @return array{expiresIn: ?int, purpose: ?non-empty-string}
     */
    private function readClaims(#[SensitiveParameter] string $assertion): array
    {
        $parts = explode('.', substr($assertion, strlen(AssertionTransport::TOKEN_PREFIX)));
        $payload = json_decode((string) base64_decode(strtr($parts[1] ?? '', '-_', '+/'), true), true);
        $expiresAt = is_array($payload) ? ($payload['exp'] ?? null) : null;
        $scope = is_array($payload) ? ($payload['scope'] ?? null) : null;

        return [
            'expiresIn' => is_int($expiresAt) ? max(0, $expiresAt - ($this->clock)()) : null,
            'purpose' => is_string($scope) && $scope !== '' && !str_starts_with($scope, self::AUTHORITY_SCOPE_PREFIX)
                ? $scope
                : null,
        ];
    }

    /**
     * An assertion is accepted only from a service that proves its identity and may act with one.
     */
    private function checkSender(Request $request): void
    {
        $header = (string) $request->headers->get(ApplicationTokenAuthenticator::SERVICE_ACCOUNT_HEADER);
        if (preg_match('/^Bearer\s+([\x21-\x7E]+)$/iD', $header, $matches) !== 1) {
            throw new CustomUserMessageAuthenticationException(
                'An assertion requires the identity of the calling service.',
                [],
                Response::HTTP_UNAUTHORIZED,
            );
        }

        try {
            $sender = ApplicationToken::fromVerifyResponse(
                $this->manageApiClientFactory->getClientForServiceAccountToken($matches[1])->verifyToken(),
            );
        } catch (ManageApiClientException $e) {
            $refused = !$e instanceof MaintenanceException
                && in_array($e->getCode(), [Response::HTTP_UNAUTHORIZED, Response::HTTP_FORBIDDEN], true);
            if ($refused) {
                throw new CustomUserMessageAuthenticationException(
                    'Invalid identity of the calling service.',
                    [],
                    Response::HTTP_UNAUTHORIZED,
                );
            }
            throw $this->senderCheckUnavailable($e);
        } catch (RuntimeException $e) {
            throw $this->senderCheckUnavailable($e);
        }

        if (!in_array(self::SENDER_SCOPE, $sender->getScopes(), true)) {
            throw new CustomUserMessageAuthenticationException(
                sprintf('The calling service is missing the scope "%s".', self::SENDER_SCOPE),
                [],
                Response::HTTP_FORBIDDEN,
            );
        }
    }

    private function senderCheckUnavailable(Throwable $e): CustomUserMessageAuthenticationException
    {
        $this->logger->warning('The calling service of an assertion could not be checked.', [
            'reason' => $e::class,
        ]);

        return new CustomUserMessageAuthenticationException(
            'The calling service cannot be checked at the moment.',
            [],
            $e instanceof MaintenanceException ? Response::HTTP_SERVICE_UNAVAILABLE : Response::HTTP_BAD_GATEWAY,
        );
    }
}
