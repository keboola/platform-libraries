<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use Keboola\ApiBundle\Exception\ContextualAuthenticationException;
use Keboola\ApiBundle\Exception\StorageMaintenanceAuthenticationException;
use Symfony\Component\Security\Core\Exception\CustomUserMessageAuthenticationException;

/**
 * What a client is told about a refusal, without the exception itself.
 *
 * An exception holds its previous ones, whose HTTP requests carry credentials, and its trace
 * arguments, which hold the incoming request. Before PHP 8.3 a WeakMap entry that references its
 * own key this way is never collected.
 */
final class RefusedAuthentication
{
    /**
     * @param array<mixed> $messageData
     * @param ?array<mixed> $context
     */
    private function __construct(
        private readonly string $message,
        private readonly array $messageData,
        private readonly int $code,
        private readonly ?array $context,
        private readonly bool $storageMaintenance,
        private readonly ?int $retryAfter,
    ) {
    }

    public static function of(CustomUserMessageAuthenticationException $e): self
    {
        return new self(
            $e->getMessageKey(),
            $e->getMessageData(),
            $e->getCode(),
            $e instanceof ContextualAuthenticationException ? $e->getContext() : null,
            $e instanceof StorageMaintenanceAuthenticationException,
            $e instanceof StorageMaintenanceAuthenticationException ? $e->getRetryAfter() : null,
        );
    }

    public function toException(): CustomUserMessageAuthenticationException
    {
        if ($this->storageMaintenance) {
            return new StorageMaintenanceAuthenticationException($this->message, null, $this->retryAfter);
        }
        if ($this->context !== null) {
            return new ContextualAuthenticationException($this->message, $this->code, $this->context);
        }

        return new CustomUserMessageAuthenticationException($this->message, $this->messageData, $this->code);
    }
}
