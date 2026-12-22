<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use Closure;
use Keboola\ApiBundle\Security\ApplicationToken\ApplicationToken;
use Keboola\ApiBundle\Security\ApplicationToken\ApplicationTokenAuthenticator;
use Keboola\ApiBundle\Security\ApplicationToken\ManageApiClientFactory;
use Keboola\ApiBundle\Security\StorageApiToken\RequestToken;
use Keboola\ApiBundle\Security\StorageApiToken\RequestTokenType;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenFactory;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\ManageApi\ClientException as ManageApiClientException;
use Keboola\ManageApi\MaintenanceException;
use LogicException;
use Psr\Log\LoggerInterface;
use RuntimeException;
use SensitiveParameter;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Exception\HttpException;
use Symfony\Component\Security\Core\Exception\AuthenticationException;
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
    private const RESERVED_PURPOSE_PREFIX = 'authority:';

    /** A Storage token starts with the id of its project. */
    private const STORAGE_TOKEN_PATTERN = '/^([1-9][0-9]{0,17})-/';

    /** @var WeakMap<Request, AssertionStorageApiToken|AuthenticationException> */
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

    /**
     * @return non-empty-string
     */
    public function getPurpose(): string
    {
        if ($this->purpose === null || $this->purpose === '') {
            throw new LogicException(
                'keboola_api.assertion_purpose must be set while keboola_api.assertion_enabled is on.',
            );
        }

        // Connection keeps this prefix for the assertions of an authority.
        if (str_starts_with($this->purpose, self::RESERVED_PURPOSE_PREFIX)) {
            throw new LogicException(sprintf(
                'keboola_api.assertion_purpose must not start with "%s".',
                self::RESERVED_PURPOSE_PREFIX,
            ));
        }

        return $this->purpose;
    }

    public function authenticate(Request $request, RequestToken $credential): AssertionStorageApiToken
    {
        if (!isset($this->results[$request])) {
            try {
                $this->results[$request] = $this->createToken($request, $credential);
            } catch (AuthenticationException $e) {
                $this->results[$request] = $e;
            }
        }

        $result = $this->results[$request];
        if ($result instanceof AuthenticationException) {
            throw $result;
        }

        return $result;
    }

    private function createToken(Request $request, RequestToken $credential): AssertionStorageApiToken
    {
        $token = $credential->token;
        assert($token !== '');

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
        $projectId = $this->findProjectId($request, $credential);
        $clientIp = $request->getClientIp();
        $purpose = $this->getPurpose();

        try {
            $exchanged = $this->exchanger->exchange($projectId, $subjectToken, $purpose, $clientIp);
        } catch (AssertionExchangeException $e) {
            throw $this->tokenFactory->mapExchangeError($e->status, $e->stringCode, $e);
        }

        // The service that holds the credential asks again, with the credential.
        $renew = fn(): ExchangedAssertion => $this->renew($exchanged->projectId, $subjectToken, $clientIp);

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

        // A service further down replaces the assertion itself.
        $renew = fn(string $current): ExchangedAssertion => $this->renew($projectId, $current, $clientIp);

        return $this->tokenFactory->verifyAssertion($request, $this->createCredential(
            $assertion,
            $this->readLifetime($assertion),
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
     */
    private function renew(
        int $projectId,
        #[SensitiveParameter]
        string $subjectToken,
        ?string $clientIp,
    ): ExchangedAssertion {
        try {
            return $this->exchanger->exchange($projectId, $subjectToken, $this->getPurpose(), $clientIp);
        } catch (AssertionExchangeException $e) {
            $mapped = $this->tokenFactory->mapExchangeError($e->status, $e->stringCode, $e);
            throw new HttpException($mapped->getCode(), $mapped->getMessage(), $e);
        }
    }

    private function findProjectId(Request $request, RequestToken $credential): ?int
    {
        if ($request->headers->has(self::PROJECT_ID_HEADER)
            || $credential->type === RequestTokenType::Programmatic
        ) {
            return $this->tokenFactory->extractProjectId($request);
        }

        if ($credential->type === RequestTokenType::StorageToken
            && preg_match(self::STORAGE_TOKEN_PATTERN, $credential->token, $matches) === 1
        ) {
            return (int) $matches[1];
        }

        return null;
    }

    /**
     * Seconds left according to the `exp` claim. The signature is not checked here: Storage verifies the
     * assertion, and the value only decides when to replace it.
     */
    private function readLifetime(#[SensitiveParameter] string $assertion): ?int
    {
        $parts = explode('.', substr($assertion, strlen(AssertionTransport::TOKEN_PREFIX)));
        $payload = json_decode((string) base64_decode(strtr($parts[1] ?? '', '-_', '+/'), true), true);
        $expiresAt = is_array($payload) ? ($payload['exp'] ?? null) : null;

        return is_int($expiresAt) ? max(0, $expiresAt - ($this->clock)()) : null;
    }

    /**
     * An assertion is accepted only from a service that proves its identity and may act with one.
     */
    private function checkSender(Request $request): void
    {
        $header = (string) $request->headers->get(ApplicationTokenAuthenticator::SERVICE_ACCOUNT_HEADER);
        if (preg_match('/^Bearer\s+(\S+)$/i', $header, $matches) !== 1) {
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
                    $e,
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
            $e,
        );
    }
}
