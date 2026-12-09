<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Storage;

use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApiBranch\ClientWrapper;
use Psr\Log\LoggerInterface;

/**
 * Applies the policy tags of the mapping to a table which already exists, before the table is loaded.
 *
 * The mapping is the source of truth: a column without a tag gets the configured one and a column with a
 * different tag gets it replaced. A tag is never removed - a column which is not in the mapping keeps the tag it
 * has. The tags are compared as plain strings; Storage treats a tag named differently but identical to the
 * current one as no change.
 */
class TablePolicyTagModifier
{
    public function __construct(
        private readonly ClientWrapper $clientWrapper,
        private readonly LoggerInterface $logger,
    ) {
    }

    /**
     * @param array<string, string> $policyTags policy tag resource name keyed by column name
     */
    public function updatePolicyTags(TableInfo $tableInfo, array $policyTags): void
    {
        if ($policyTags === []) {
            return;
        }

        $currentTags = array_change_key_case($tableInfo->getColumnPolicyTags(), CASE_LOWER);
        $columnUpdates = [];
        $unknownColumns = [];
        foreach ($policyTags as $configuredColumn => $policyTag) {
            $columnName = self::findColumn($tableInfo->getColumns(), (string) $configuredColumn);
            if ($columnName === null) {
                $unknownColumns[] = (string) $configuredColumn;
                continue;
            }
            if (($currentTags[strtolower($columnName)] ?? null) === $policyTag) {
                continue;
            }
            $columnUpdates[] = [
                'name' => $columnName,
                'policyTag' => $policyTag,
            ];
        }

        if ($unknownColumns !== []) {
            // A column the table does not have would be created by the load without the tag. Adding it here is
            // not safe either: a misspelled name would get a tagged empty column while the real one loads
            // unprotected.
            throw new InvalidOutputException(sprintf(
                'Table "%s": column(s) "%s" in "policy_tags" are not in the table. Declare them in "schema" or ' .
                '"columns" to add them with their policy tag.',
                $tableInfo->getId(),
                implode('", "', $unknownColumns),
            ));
        }

        if ($columnUpdates === []) {
            return;
        }

        $this->logger->info(sprintf(
            'Setting policy tags of column(s) "%s" of table "%s".',
            implode('", "', array_column($columnUpdates, 'name')),
            $tableInfo->getId(),
        ));

        try {
            $this->clientWrapper->getTableAndFileStorageClient()->updateTableDefinition(
                $tableInfo->getId(),
                ['columns' => $columnUpdates],
            );
        } catch (ClientException $e) {
            if ($e->getCode() < 400 || $e->getCode() >= 500) {
                // A Storage outage, a Data Catalog that did not answer (502) and a connection error stay
                // a retryable application error.
                throw $e;
            }
            throw new InvalidOutputException(
                sprintf(
                    'Cannot set policy tags of table "%s": %s',
                    $tableInfo->getId(),
                    $e->getMessage(),
                ),
                $e->getCode(),
                $e,
            );
        }
    }

    /**
     * @param array<int|string> $tableColumns
     */
    private static function findColumn(array $tableColumns, string $columnName): ?string
    {
        foreach ($tableColumns as $tableColumn) {
            if (strcasecmp((string) $tableColumn, $columnName) === 0) {
                return (string) $tableColumn;
            }
        }
        return null;
    }
}
