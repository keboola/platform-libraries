<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\SandboxesService;

use Keboola\PermissionChecker\Authz\AppAction;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\StorageApiToken;

/**
 * Asks Connection about actions on data apps. Where the rules decide, it lets everybody through, so it goes beside
 * the checks of the service, which compare the project of an app.
 */
class CanAccessApps implements ServiceActionCheckInterface
{
    /** @var array<AppAction> */
    private readonly array $actions;

    public function __construct(AppAction $action, AppAction ...$moreActions)
    {
        $this->actions = [$action, ...$moreActions];
    }

    public function getAuthzChecks(): array
    {
        $checks = [];
        foreach ($this->actions as $action) {
            $checks[] = new AuthzCheck($action->value);
        }

        return $checks;
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        // no rule of a role: every token may do with an app of its project what the service lets it do
    }
}
