<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

enum VariableOperation: string
{
    case CREATE = 'vault:variable:create';
    case UPDATE = 'vault:variable:update';
    case DELETE = 'vault:variable:delete';
}
