<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use RuntimeException;
use Throwable;

/**
 * A failed exchange. The message never carries the response body, which could echo token material.
 */
final class AssertionExchangeException extends RuntimeException
{
    /**
     * @param int $status HTTP status of Connection's answer, 0 when there is no usable answer.
     */
    public function __construct(
        string $message,
        public readonly int $status = 0,
        public readonly ?string $stringCode = null,
        ?Throwable $previous = null,
    ) {
        parent::__construct($message, $status, $previous);
    }
}
