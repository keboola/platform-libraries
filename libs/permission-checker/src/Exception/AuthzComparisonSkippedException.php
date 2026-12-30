<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Exception;

/**
 * A client did not ask on purpose, because the answer would only be compared and there is no more time for it.
 * The client records this itself, the checker does not record it again. Should it be thrown where the answer
 * decides, it is no answer like any other.
 */
class AuthzComparisonSkippedException extends AuthzUnavailableException
{
}
