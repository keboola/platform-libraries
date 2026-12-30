<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase;

use Closure;
use GuzzleHttp\HandlerStack;
use Psr\Log\LoggerInterface;

class ApiClientOptions
{
    public const DEFAULT_BACKOFF_MAX_TRIES = 5;
    public const DEFAULT_CONNECT_TIMEOUT = 10;
    public const DEFAULT_REQUEST_TIMEOUT = 120;

    /**
     * @param int<0, max> $backoffMaxTries
     * @param null|Closure|HandlerStack $requestHandler A HandlerStack is copied when the client is built,
     *     so middleware pushed on it later does not apply to that client.
     */
    public function __construct(
        public readonly string $userAgent = 'Keboola PHP API Client',
        public readonly int $backoffMaxTries = self::DEFAULT_BACKOFF_MAX_TRIES,
        public readonly int $connectTimeout = self::DEFAULT_CONNECT_TIMEOUT,
        public readonly int $requestTimeout = self::DEFAULT_REQUEST_TIMEOUT,
        public readonly null|Closure|HandlerStack $requestHandler = null,
        public readonly ?LoggerInterface $logger = null,
    ) {
    }
}
