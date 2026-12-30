<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\StorageApiBranch\StorageApiToken;

class OwnAuthzClient implements AuthzClientInterface
{
    public function check(StorageApiToken $token, array $checks, bool $compareOnly): array
    {
        throw new AuthzUnavailableException();
    }
}
