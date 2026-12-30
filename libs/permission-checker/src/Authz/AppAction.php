<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

/**
 * Actions on a data app. They are bound to the project, not to a branch.
 */
enum AppAction: string
{
    case LIST = 'sandboxes:app:list';
    case DETAIL = 'sandboxes:app:detail';
    case CREATE = 'sandboxes:app:create';
    case UPDATE = 'sandboxes:app:update';
    case DELETE = 'sandboxes:app:delete';
    case DEPLOY = 'sandboxes:app:deploy';
    case CREDENTIAL_MANAGE = 'sandboxes:app:credential:manage';
}
