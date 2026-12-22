<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken;

use SensitiveParameter;

/**
 * Tells the token a Kubernetes pod holds, a ServiceAccount JWT, from any other credential.
 *
 * A pod sends its own token to the services, so such a token is never exchanged. The signature is not checked
 * here: the answer only picks the way the credential is verified, and on that way Storage has to name a pod.
 */
final class PodIdentity
{
    private const SERVICE_ACCOUNT_SUBJECT_PREFIX = 'system:serviceaccount:';

    public static function isPodToken(#[SensitiveParameter] string $token): bool
    {
        $parts = explode('.', $token);
        if (count($parts) !== 3) {
            return false;
        }
        $payload = json_decode((string) base64_decode(strtr($parts[1], '-_', '+/'), true), true);
        $subject = is_array($payload) ? ($payload['sub'] ?? null) : null;

        return is_string($subject) && str_starts_with($subject, self::SERVICE_ACCOUNT_SUBJECT_PREFIX);
    }
}
