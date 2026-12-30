<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Exception;

use Keboola\CommonExceptions\UserExceptionInterface;
use RuntimeException;
use Throwable;

/**
 * The credential of the user is unknown, expired or revoked.
 */
class AuthzSubjectInvalidException extends RuntimeException implements UserExceptionInterface
{
    public function __construct(?Throwable $previous = null)
    {
        parent::__construct('Invalid authentication token.', 401, $previous);
    }
}
