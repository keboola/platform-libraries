<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

enum ScheduleOperation: string
{
    case CREATE = 'scheduler:schedule:create';
    case UPDATE = 'scheduler:schedule:update';
    case DELETE = 'scheduler:schedule:delete';
}
