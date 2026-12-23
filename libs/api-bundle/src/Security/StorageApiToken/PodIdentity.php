<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken;

use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTransport;
use SensitiveParameter;

/**
 * Tells the token a Kubernetes pod holds, a ServiceAccount JWT, from any other credential.
 *
 * The signature is not checked here: the answer only picks the way of the credential, and Connection verifies the
 * token on each of them.
 */
final class PodIdentity
{
    private const SERVICE_ACCOUNT_SUBJECT_PREFIX = 'system:serviceaccount:';

    /**
     * A value which holds the token of a pod counts as one: any three neighbouring parts of it, split at dots
     * and commas, may be that token. So a list, or a token with something appended, is not sent on as an
     * ordinary credential.
     */
    public static function isPodToken(#[SensitiveParameter] string $token): bool
    {
        $parts = array_map('trim', preg_split('/[.,]/', $token) ?: []);
        for ($i = 0; $i + 2 < count($parts); $i++) {
            // The subject of an assertion may name a ServiceAccount too.
            if (!AssertionTransport::isAssertion($parts[$i]) && self::isServiceAccountPayload($parts[$i + 1])) {
                return true;
            }
        }

        return false;
    }

    private static function isServiceAccountPayload(#[SensitiveParameter] string $part): bool
    {
        $payload = json_decode((string) base64_decode(strtr($part, '-_', '+/'), true), true);
        $subject = is_array($payload) ? ($payload['sub'] ?? null) : null;

        return is_string($subject) && str_starts_with($subject, self::SERVICE_ACCOUNT_SUBJECT_PREFIX);
    }
}
