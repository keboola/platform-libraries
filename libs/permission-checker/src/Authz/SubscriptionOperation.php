<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

enum SubscriptionOperation: string
{
    case CREATE = 'notification:subscription:create';
    case DELETE = 'notification:subscription:delete';
}
