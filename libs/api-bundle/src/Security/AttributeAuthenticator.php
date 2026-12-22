<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security;

use Keboola\ApiBundle\Attribute\AuthAttributeInterface;
use Keboola\ApiBundle\Attribute\StorageApiTokenAuth;
use Keboola\ApiBundle\Exception\ContextualHttpException;
use Keboola\ApiBundle\Exception\RetryAfterAwareExceptionInterface;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTransport;
use Keboola\ApiBundle\Security\StorageApiToken\PodIdentity;
use Keboola\ApiBundle\Security\StorageApiToken\RequestToken;
use Keboola\ApiBundle\Util\ControllerReflector;
use Keboola\CommonExceptions\ExceptionWithContextInterface;
use Keboola\ErrorControl\ErrorResponse;
use Psr\Container\ContainerInterface;
use ReflectionAttribute;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Exception\HttpException;
use Symfony\Component\Security\Core\Authentication\Token\TokenInterface as SymfonyTokenInterface;
use Symfony\Component\Security\Core\Exception\AccessDeniedException;
use Symfony\Component\Security\Core\Exception\AuthenticationException;
use Symfony\Component\Security\Core\Exception\CustomUserMessageAuthenticationException;
use Symfony\Component\Security\Http\Authenticator\AbstractAuthenticator;
use Symfony\Component\Security\Http\Authenticator\Passport\Badge\UserBadge;
use Symfony\Component\Security\Http\Authenticator\Passport\SelfValidatingPassport;

class AttributeAuthenticator extends AbstractAuthenticator
{
    public function __construct(
        private readonly ControllerReflector $controllerReflector,
        private readonly ContainerInterface $authenticators,
        private readonly bool $assertionEnabled = false,
        private readonly bool $assertionPodsEnabled = false,
    ) {
    }

    public function supports(Request $request): ?bool
    {
        return count($this->getControllerAuthAttributes($request)) > 0;
    }

    public function authenticate(Request $request): SelfValidatingPassport
    {
        $authAttributes = $this->getControllerAuthAttributes($request);
        $authAttributes = $this->restrictToCallerCredential($request, $authAttributes);

        foreach ($authAttributes as $authAttribute) {
            $authenticator = $this->authenticators->get($authAttribute->getName());
            assert($authenticator instanceof TokenAuthenticatorInterface);

            $credential = $authenticator->extractCredential($request);

            if ($credential === null) {
                if (!isset($error) || !self::outranksMissingCredential($error)) {
                    $error = new CustomUserMessageAuthenticationException('Authentication token is missing');
                }
                continue;
            }

            $authAttributeInstance = $authAttribute->newInstance();

            try {
                $authorizedToken = $authenticator->authenticateToken($authAttributeInstance, $credential, $request);
            } catch (AuthenticationException $error) {
                continue;
            }

            try {
                $authenticator->authorizeToken($authAttributeInstance, $authorizedToken);
            } catch (AccessDeniedException $e) {
                $error = new CustomUserMessageAuthenticationException(
                    $e->getMessage(),
                    [],
                    Response::HTTP_FORBIDDEN,
                    $e,
                );
                continue;
            }

            $userBadge = new UserBadge(
                $authorizedToken->getUserIdentifier(),
                fn () => $authorizedToken,
            );

            return new SelfValidatingPassport($userBadge);
        }

        throw $error ?? new CustomUserMessageAuthenticationException('No API token provided');
    }

    public function onAuthenticationSuccess(
        Request $request,
        SymfonyTokenInterface $token,
        string $firewallName,
    ): ?Response {
        return null;
    }

    public function onAuthenticationFailure(Request $request, AuthenticationException $exception): ?Response
    {
        $errorMessage = $exception instanceof CustomUserMessageAuthenticationException ?
            $exception->getMessage() :
            'Authorization failed';

        $statusCode = $exception->getCode() > 0 ? $exception->getCode() : Response::HTTP_UNAUTHORIZED;

        $response = ErrorResponse::fromException(
            $exception instanceof ExceptionWithContextInterface
                ? new ContextualHttpException($statusCode, $errorMessage, $exception->getContext(), $exception)
                : new HttpException($statusCode, $errorMessage, $exception),
        );

        if ($exception instanceof RetryAfterAwareExceptionInterface && $exception->getRetryAfter() !== null) {
            $response->headers->set('Retry-After', (string) $exception->getRetryAfter());
        }

        return $response;
    }

    /**
     * A request with the token of a pod is decided by that alone. So is one with an assertion while a switch
     * is on, and one with any credential of a caller while `assertion_enabled` is on. Where
     * a route also accepts the application identity, a refused caller must not get through as the
     * service that sent the request, and neither may the order of the attributes decide that.
     *
     * @param list<ReflectionAttribute<AuthAttributeInterface>> $authAttributes
     * @return list<ReflectionAttribute<AuthAttributeInterface>>
     */
    private function restrictToCallerCredential(Request $request, array $authAttributes): array
    {
        $credential = RequestToken::tryFromRequest($request);
        if ($credential === null
            || !($this->assertionEnabled
                || PodIdentity::isPodToken($credential->token)
                || ($this->assertionPodsEnabled && AssertionTransport::isAssertion($credential->token)))
        ) {
            return $authAttributes;
        }

        $storageAttributes = array_values(array_filter(
            $authAttributes,
            static fn(ReflectionAttribute $attribute): bool
                => is_a($attribute->getName(), StorageApiTokenAuth::class, true),
        ));

        return $storageAttributes === [] ? $authAttributes : $storageAttributes;
    }

    private static function outranksMissingCredential(AuthenticationException $error): bool
    {
        return $error->getCode() >= Response::HTTP_INTERNAL_SERVER_ERROR;
    }

    /**
     * @return list<ReflectionAttribute<AuthAttributeInterface>>
     */
    private function getControllerAuthAttributes(Request $request): array
    {
        $controller = $request->attributes->get('_controller');
        if ($controller === null) {
            return [];
        }

        $controllerMethodReflection = $this->controllerReflector->resolveControllerMethod($controller);
        if ($controllerMethodReflection === null) {
            return [];
        }

        return $controllerMethodReflection->getDeclaringClass()->getAttributes(
            AuthAttributeInterface::class,
            ReflectionAttribute::IS_INSTANCEOF,
        );
    }
}
