<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

use Keboola\PermissionChecker\PermissionCheckInterface;

/**
 * A check whose rule also tests something which no right of a role says, such as a feature of the project. The
 * answer of Connection replaces the rule, not these tests.
 */
interface ConditionalServiceActionCheckInterface extends ServiceActionCheckInterface
{
    /**
     * @return non-empty-list<PermissionCheckInterface> checks which have to pass also where Connection decides;
     *     the rule of the check includes them
     */
    public function getRequiredChecks(): array;
}
