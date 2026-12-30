<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\JobQueue;

use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\PermissionCheckInterface;
use Keboola\PermissionChecker\StorageApiToken;

class HasQueueFeature implements PermissionCheckInterface
{
    public function checkPermissions(StorageApiToken $token): void
    {
        if (!$token->hasFeature(Feature::QUEUE_V2)) {
            throw PermissionDeniedException::missingFeature(Feature::QUEUE_V2);
        }
    }
}
