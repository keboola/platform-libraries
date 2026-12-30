<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Exception;

use Keboola\CommonExceptions\UserExceptionInterface;
use RuntimeException;
use Throwable;

/**
 * Nobody answered whether the action is allowed. This is not a refusal: it is deliberately not a
 * {@see PermissionDeniedException}, so that a service which handles refusals does not turn it into a 403.
 */
class AuthzUnavailableException extends RuntimeException implements UserExceptionInterface
{
    public function __construct(?Throwable $previous = null)
    {
        parent::__construct('Permissions cannot be checked at the moment, try again later.', 503, $previous);
    }
}
