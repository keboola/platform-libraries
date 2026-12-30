<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

enum JobOperation: string
{
    case RUN = 'queue:job:run';
    case CANCEL = 'queue:job:cancel';
}
