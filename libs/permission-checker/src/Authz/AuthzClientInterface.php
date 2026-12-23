<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

use Keboola\PermissionChecker\Exception\AuthzSubjectInvalidException;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\StorageApiBranch\StorageApiToken;

/**
 * Asks Connection. The implementation owns the transport: the identity of the service, the credential the user
 * sent (which may differ from the Storage token the service works with), the address of the user and the timeouts.
 */
interface AuthzClientInterface
{
    public const MAX_CHECKS = 100;

    /**
     * @param non-empty-list<AuthzCheck> $checks at most {@see self::MAX_CHECKS}
     * @param bool $compareOnly the answer does not decide, so the caller must not wait long for it
     * @return list<AuthzDecision> one per check, in the order of the checks
     * @throws AuthzSubjectInvalidException the credential of the user is not valid
     * @throws AuthzUnavailableException there is no answer
     * @throws \Keboola\PermissionChecker\Exception\AuthzComparisonSkippedException only with $compareOnly: the
     *     client did not ask on purpose and has recorded that itself
     */
    public function check(StorageApiToken $token, array $checks, bool $compareOnly): array;
}
