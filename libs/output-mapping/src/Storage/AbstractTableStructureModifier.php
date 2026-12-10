<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Storage;

use Keboola\Datatype\Definition\Bigquery;
use Keboola\OutputMapping\Exception\PrimaryKeyNotChangedException;
use Keboola\StorageApi\BranchAwareClient;
use Keboola\StorageApi\Client;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApiBranch\ClientWrapper;
use Psr\Log\LoggerInterface;

abstract class AbstractTableStructureModifier
{
    private const BIGQUERY_BACKEND = 'bigquery';

    protected readonly Client|BranchAwareClient $client;

    public function __construct(
        ClientWrapper $clientWrapper,
        protected readonly LoggerInterface $logger,
    ) {
        $this->client = $clientWrapper->getTableAndFileStorageClient();
    }

    protected function modifyPrimaryKey(
        string $tableId,
        array $tablePrimaryKey,
        array $configPrimaryKey,
    ): void {
        $this->logger->warning(sprintf(
            'Modifying primary key of table "%s" from "%s" to "%s".',
            $tableId,
            join(', ', $tablePrimaryKey),
            join(', ', $configPrimaryKey),
        ));
        if ($this->removePrimaryKey($tableId, $tablePrimaryKey)) {
            // modify primary key
            try {
                if (count($configPrimaryKey)) {
                    $this->client->createTablePrimaryKey($tableId, $configPrimaryKey);
                }
            } catch (ClientException $e) {
                $message = sprintf('Error changing primary key of table %s: %s', $tableId, $e->getMessage());
                $this->logger->warning($message);

                // rollback to original state
                if (count($tablePrimaryKey) > 0) {
                    $this->client->createTablePrimaryKey($tableId, $tablePrimaryKey);
                }

                throw new PrimaryKeyNotChangedException($message, $e->getCode(), $e);
            }
        }
    }

    protected function removePrimaryKey(
        string $tableId,
        array $tablePrimaryKey,
    ): bool {
        if (count($tablePrimaryKey) > 0) {
            try {
                $this->client->removeTablePrimaryKey($tableId);
            } catch (ClientException $e) {
                // warn and go on
                $this->logger->warning(
                    "Error deleting primary key of table {$tableId}: " . $e->getMessage(),
                );
                return false;
            }
        }
        return true;
    }

    /**
     * The policy tag configured for a column, matched case-insensitively as Storage matches column names.
     *
     * @param array<string, string> $policyTags
     */
    protected static function findPolicyTag(array $policyTags, string $columnName): ?string
    {
        foreach ($policyTags as $taggedColumn => $policyTag) {
            if (strcasecmp((string) $taggedColumn, $columnName) === 0) {
                return $policyTag;
            }
        }
        return null;
    }

    /**
     * Adds the policy tag to the request of a column being added, so the column is created protected and Storage
     * validates the tag before the column exists. Storage accepts a tag as the only attribute of a column of an
     * untyped table, and next to the type of a column of a typed table.
     *
     * A typed BigQuery column added by its base type alone is sent with the definition Storage derives from that
     * base type instead: the native type of the base type, nullable, without length or default (connection's
     * BigqueryAddColumnToTableRequest::createColumnDefinition()). The column gets the same type as before and
     * carries the tag from the start.
     *
     * @return array{0: ?array, 1: ?string} the definition and the base type to send
     */
    protected static function withPolicyTag(
        ?array $definition,
        ?string $basetype,
        bool $tableIsTyped,
        string $backend,
        ?string $policyTag,
    ): array {
        if ($policyTag === null) {
            return [$definition, $basetype];
        }
        if (!$tableIsTyped || isset($definition['type'])) {
            $definition = $definition ?? [];
            $definition['policyTag'] = $policyTag;
            return [$definition, $basetype];
        }
        if ($basetype !== null && $backend === self::BIGQUERY_BACKEND) {
            return [
                [
                    'type' => Bigquery::getTypeByBasetype($basetype),
                    'nullable' => true,
                    'policyTag' => $policyTag,
                ],
                null,
            ];
        }
        // Another backend refuses a policy tag; TablePolicyTagModifier sends it, so the job fails there.
        return [$definition, $basetype];
    }

    /**
     * A Storage server error (5xx), such as a Data Catalog that did not answer (502), stays a retryable application
     * error. Anything else is the caller's fault, including a failed Storage job, which the client reports without
     * an HTTP status (code 0) - the same rule as AbstractLoadTableTask::start().
     */
    protected static function isUserError(ClientException $e): bool
    {
        return $e->getCode() < 500;
    }
}
