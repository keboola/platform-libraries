<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

use Keboola\PermissionChecker\PermissionCheckInterface;

/**
 * A check whose question Connection can answer. From the enforced stage on the answer replaces the whole rule of
 * the check, so a check with a condition Connection does not know about must not implement this.
 */
interface ServiceActionCheckInterface extends PermissionCheckInterface
{
    /**
     * @return list<AuthzCheck> empty when the caller did not give what the question needs; the rule of the check
     *     then decides in every stage
     */
    public function getAuthzChecks(): array;
}
