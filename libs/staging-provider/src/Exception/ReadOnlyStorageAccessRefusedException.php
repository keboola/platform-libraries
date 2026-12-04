<?php

declare(strict_types=1);

namespace Keboola\StagingProvider\Exception;

use Keboola\CommonExceptions\UserExceptionInterface;
use Keboola\StorageApi\ClientException;

class ReadOnlyStorageAccessRefusedException extends StagingProviderException implements UserExceptionInterface
{
    private const REFUSED_STATUS_CODE = 403;
    private const REFUSED_STRING_CODE = 'storage.tokens.customRoleReachRefused';
    private const REFUSED_RULE = 'workspace.readOnlyStorage';

    public function __construct(ClientException $previous)
    {
        parent::__construct(
            'Limited tokens cannot use read-only storage access. Set "read_only_storage_access" to false to use '
            . 'copy input mapping, or use a token with "canManageBuckets".',
            0,
            $previous,
        );
    }

    public static function isRefusal(ClientException $e): bool
    {
        $body = $e->getContextParams();

        return $e->getCode() === self::REFUSED_STATUS_CODE
            && $e->getStringCode() === self::REFUSED_STRING_CODE
            && is_array($body)
            && ($body['params']['rule'] ?? null) === self::REFUSED_RULE;
    }
}
