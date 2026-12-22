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
     * A list separated by commas is the token of a pod when any of its values is.
     */
    public static function isPodToken(#[SensitiveParameter] string $token): bool
    {
        foreach (explode(',', $token) as $value) {
            if (self::isServiceAccountToken(trim($value))) {
                return true;
            }
        }

        return false;
    }

    private static function isServiceAccountToken(#[SensitiveParameter] string $token): bool
    {
        // The subject of an assertion may name a ServiceAccount too.
        if (AssertionTransport::isAssertion($token)) {
            return false;
        }
        $parts = explode('.', $token);
        if (count($parts) !== 3) {
            return false;
        }
        $payload = json_decode((string) base64_decode(strtr($parts[1], '-_', '+/'), true), true);
        $subject = is_array($payload) ? ($payload['sub'] ?? null) : null;

        return is_string($subject) && str_starts_with($subject, self::SERVICE_ACCOUNT_SUBJECT_PREFIX);
    }
}
