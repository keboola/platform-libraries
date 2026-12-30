<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken;

use Keboola\ApiBundle\Attribute\AuthAttributeInterface;
use Keboola\ApiBundle\Attribute\StorageApiTokenAuth;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTokenFactory;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTransport;
use Keboola\ApiBundle\Security\TokenAuthenticatorInterface;
use Keboola\ApiBundle\Security\TokenInterface;
use Keboola\StorageApiBranch\Factory\AuthType;
use LogicException;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Security\Core\Exception\AccessDeniedException;
use Symfony\Component\Security\Core\Exception\CustomUserMessageAuthenticationException;

/**
 * Authenticates a Storage API token. Legacy tokens (X-StorageApi-Token / Bearer) are verified
 * directly against Storage API. Connection programmatic tokens (kbc_at_* / kbc_pat_*) are
 * exchanged through Manage API's auth-bridge resolver by default, which returns the legacy
 * Storage token together with its full detail, so no Storage verification call follows; on
 * routes opting in via {@see StorageApiTokenAuth::$passOnBearer} they are instead verified
 * directly as a bearer with the project header (pass-on), while the service-wide
 * `keboola_api.pass_on_bearer_enabled` switch is on. All paths are implemented by
 * {@see StorageApiTokenFactory} and yield a {@see StorageApiToken}; this authenticator only
 * classifies the token, picks the path and checks the required features.
 *
 * While `keboola_api.assertion_enabled` is on, none of the paths above applies: every request goes to
 * {@see AssertionTokenFactory}, pass-on routes included. `keboola_api.assertion_pods_enabled` sends only the
 * token of a pod ({@see PodIdentity}) and a received assertion there.
 *
 * The token of a pod is taken on none of the paths above. It is exchanged while either switch is on, and
 * refused otherwise. On a route with {@see StorageApiTokenAuth::$acceptJobPlatformPod} it is first verified
 * directly: the token of a job platform pod stays the value of the {@see StorageApiToken}, and of the other
 * pods only the pod of a data app goes on to the exchange. `keboola_api.assertion_refuse_pods` refuses the
 * token of every pod before any call.
 *
 * @implements TokenAuthenticatorInterface<RequestToken, StorageApiToken>
 */
class StorageApiTokenAuthenticator implements TokenAuthenticatorInterface
{
    public function __construct(
        private readonly StorageApiTokenFactory $tokenFactory,
        private readonly bool $passOnBearerEnabled,
        private readonly ?AssertionTokenFactory $assertionTokenFactory = null,
        private readonly bool $assertionEnabled = false,
        private readonly bool $assertionPodsEnabled = false,
        private readonly bool $assertionRefusePods = false,
    ) {
        // The container build does not see the values of env placeholders.
        if ($assertionPodsEnabled && $assertionRefusePods) {
            throw new LogicException('assertion_pods_enabled and assertion_refuse_pods cannot both be true.');
        }
        if ($assertionEnabled || $assertionPodsEnabled) {
            if ($assertionTokenFactory === null) {
                throw new LogicException('Assertions are enabled but no AssertionTokenFactory is wired.');
            }
            // Fails on the first use of the authenticator, not only when an exchange is needed.
            $assertionTokenFactory->getPurpose();
        }
    }

    public function extractCredential(Request $request): ?RequestToken
    {
        return RequestToken::tryFromRequest($request);
    }

    /**
     * Routes the already-classified credential to the matching {@see StorageApiTokenFactory} method:
     * a programmatic token is exchanged for a legacy Storage token by default, or — when the route
     * opts in via {@see StorageApiTokenAuth::$passOnBearer} — passed on and verified directly as a
     * bearer with the project header; an OAuth bearer / legacy Storage token is verified. The
     * credential comes straight from {@see self::extractCredential()} — the request is not parsed
     * again here.
     *
     * @param RequestToken $credential
     */
    public function authenticateToken(
        AuthAttributeInterface $authAttribute,
        mixed $credential,
        Request $request,
    ): StorageApiToken {
        assert($authAttribute instanceof StorageApiTokenAuth);
        // Before any way is picked, with the assertion switch on or off.
        CredentialBytes::assertSendable($credential->token);

        if (PodIdentity::isPodToken($credential->token)) {
            return $this->authenticatePod($authAttribute, $credential, $request);
        }

        if ($this->assertionEnabled
            || ($this->assertionPodsEnabled && AssertionTransport::isAssertion($credential->token))
        ) {
            assert($this->assertionTokenFactory !== null);

            return $this->assertionTokenFactory->authenticate($request, $credential);
        }

        return match ($credential->type) {
            RequestTokenType::Programmatic => $this->passOnBearerEnabled && $authAttribute->passOnBearer
                ? $this->tokenFactory->verifyPassOnBearer(
                    $request,
                    $credential->token,
                    $authAttribute->acceptJobPlatformPod,
                )
                : $this->tokenFactory->exchangeFromProgrammaticToken($request, $credential->token),
            RequestTokenType::OAuthToken => $this->tokenFactory->createFromValue(
                $request,
                $credential->token,
                AuthType::BEARER,
                $authAttribute->acceptJobPlatformPod,
            ),
            // A pod sends its token as a bearer only, so this header never names one.
            RequestTokenType::StorageToken => $this->tokenFactory->createFromValue(
                $request,
                $credential->token,
                AuthType::STORAGE_TOKEN,
            ),
        };
    }

    private function authenticatePod(
        StorageApiTokenAuth $authAttribute,
        RequestToken $credential,
        Request $request,
    ): StorageApiToken {
        // A pod sends its token as a bearer only.
        if ($this->assertionRefusePods || $credential->type === RequestTokenType::StorageToken) {
            throw StorageApiTokenFactory::createPodRefusal();
        }

        if ($authAttribute->acceptJobPlatformPod) {
            try {
                $token = $this->tokenFactory->verifyPodToken($request, $credential->token);
            } catch (CustomUserMessageAuthenticationException $refusal) {
                throw $this->explainPodRefusal($refusal, $credential, $request);
            }
            $tokenInfo = $token->getTokenInfo();
            // A token which only looks like one of a pod is refused.
            if (!array_key_exists(StorageApiTokenFactory::PRINCIPAL_KIND_FIELD, $tokenInfo)) {
                throw new CustomUserMessageAuthenticationException(
                    'Invalid authentication token.',
                    [],
                    Response::HTTP_UNAUTHORIZED,
                );
            }
            $kind = $tokenInfo[StorageApiTokenFactory::PRINCIPAL_KIND_FIELD];
            if ($kind === StorageApiTokenFactory::JOB_PLATFORM_POD_KIND) {
                $this->tokenFactory->assertProjectHeaderNames($request, $tokenInfo);

                return $token;
            }
            if ($kind !== StorageApiTokenFactory::APP_POD_KIND) {
                throw StorageApiTokenFactory::createPodRefusal();
            }
        }

        if (!$this->assertionEnabled && !$this->assertionPodsEnabled) {
            throw StorageApiTokenFactory::createPodRefusal();
        }
        assert($this->assertionTokenFactory !== null);

        return $this->assertionTokenFactory->authenticate($request, $credential);
    }

    /**
     * Storage does not say why it refuses the token of a pod. While an assertion switch is on, the exchange is
     * asked, so that the app of an ended pod token or identity learns that. Its answer is used for nothing else:
     * any other one, an assertion included, leaves the refusal of Storage.
     */
    private function explainPodRefusal(
        CustomUserMessageAuthenticationException $refusal,
        RequestToken $credential,
        Request $request,
    ): CustomUserMessageAuthenticationException {
        if ((!$this->assertionEnabled && !$this->assertionPodsEnabled)
            || !in_array($refusal->getCode(), [Response::HTTP_UNAUTHORIZED, Response::HTTP_FORBIDDEN], true)
        ) {
            return $refusal;
        }
        assert($this->assertionTokenFactory !== null);

        try {
            $this->assertionTokenFactory->authenticate($request, $credential);
        } catch (CustomUserMessageAuthenticationException $e) {
            return AssertionTokenFactory::isEndOfPod($e) ? $e : $refusal;
        }

        return $refusal;
    }

    public function authorizeToken(AuthAttributeInterface $authAttribute, TokenInterface $token): void
    {
        assert($authAttribute instanceof StorageApiTokenAuth);
        assert($token instanceof StorageApiToken);

        $missingFeatures = array_diff($authAttribute->features, $token->getFeatures());
        if (count($missingFeatures) > 0) {
            throw new AccessDeniedException(sprintf(
                'Authentication token is valid but missing following features: %s',
                implode(', ', $missingFeatures),
            ));
        }
    }
}
