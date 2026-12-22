<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Psr\Http\Message\RequestInterface;
use SensitiveParameter;

/**
 * How an assertion travels between services (D100): `Authorization: Bearer kbc_txn_…` with the project,
 * the sender's own identity in `X-Kubernetes-Authorization` and the end user's IP. This class is the
 * only place that knows the header layout of an outgoing call.
 */
final class AssertionTransport
{
    public const TOKEN_PREFIX = 'kbc_txn_';
    public const CLIENT_IP_HEADER = 'X-KBC-Client-Ip';

    public static function isAssertion(#[SensitiveParameter] string $token): bool
    {
        return str_starts_with($token, self::TOKEN_PREFIX);
    }

    /**
     * @param non-empty-string $assertion
     */
    public static function apply(
        RequestInterface $request,
        #[SensitiveParameter]
        string $assertion,
        int $projectId,
        ?string $clientIp,
        RequestAuthenticatorInterface $serviceIdentity,
    ): RequestInterface {
        $request = (new BearerTokenAuthenticator($assertion, (string) $projectId))($request);
        if ($clientIp !== null) {
            $request = $request->withHeader(self::CLIENT_IP_HEADER, $clientIp);
        }

        return $serviceIdentity($request);
    }
}
