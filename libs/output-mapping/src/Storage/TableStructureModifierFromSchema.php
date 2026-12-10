<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Storage;

use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\Exception\PrimaryKeyNotChangedException;
use Keboola\OutputMapping\Mapping\MappingFromConfigurationSchemaColumn;
use Keboola\OutputMapping\Writer\Table\TableDefinitionFromSchema\TableDefinitionFromSchemaColumn;
use Keboola\StorageApi\ClientException;

class TableStructureModifierFromSchema extends AbstractTableStructureModifier
{
    /**
     * @param array<string, string> $policyTags policy tags of the mapping keyed by column name; a column added
     *     here is created with its tag
     */
    public function updateTableStructure(
        BucketInfo $bucket,
        TableInfo $table,
        TableChangesStore $changesStore,
        array $policyTags = [],
    ): void {
        if ($changesStore->hasMissingColumns()) {
            $this->addColumns($table, $bucket->backend, $changesStore->getMissingColumns(), $policyTags);
        }

        if ($changesStore->getPrimaryKey() !== null) {
            try {
                $this->modifyPrimaryKey(
                    $table->getId(),
                    $table->getPrimaryKey(),
                    $changesStore->getPrimaryKey()->getPrimaryKeyColumnNames(),
                );
            } catch (PrimaryKeyNotChangedException $e) {
                throw new InvalidOutputException($e->getMessage(), $e->getCode(), $e);
            }
        }

        if (!empty($changesStore->getDifferentColumnAttributes())) {
            $this->modifyColumnsAttributes(
                $table->getId(),
                $bucket->backend,
                $changesStore->getDifferentColumnAttributes(),
            );
        }
    }

    /**
     * @param array<string, string> $policyTags
     */
    private function addColumns(TableInfo $table, string $backend, array $missingColumns, array $policyTags): void
    {
        $columnsAdded = [];
        foreach ($missingColumns as $missingColumn) {
            $columnData = new TableDefinitionFromSchemaColumn($missingColumn, $backend);

            $requestData = $columnData->getRequestData();
            $definition = $requestData['definition'] ?? null;
            $baseType = $requestData['basetype'] ?? null;
            try {
                [$definition, $baseType] = self::withPolicyTag(
                    $table->isTyped() ? $definition : null,
                    $table->isTyped() ? $baseType : null,
                    $table->isTyped(),
                    $backend,
                    self::findPolicyTag($policyTags, (string) $requestData['name']),
                );
                $this->client->addTableColumn(
                    $table->getId(),
                    $requestData['name'],
                    $definition,
                    $baseType,
                );
                $columnsAdded[] = $requestData['name'];
            } catch (ClientException $e) {
                // remove added columns
                foreach ($columnsAdded as $item) {
                    $this->client->deleteTableColumn($table->getId(), $item);
                }
                if (!self::isUserError($e)) {
                    throw $e;
                }
                throw new InvalidOutputException($e->getMessage(), $e->getCode(), $e);
            }
        }
    }

    /**
     * @param MappingFromConfigurationSchemaColumn[] $columns
     */
    private function modifyColumnsAttributes(
        string $tableId,
        string $backend,
        array $columns,
    ): void {
        foreach ($columns as $column) {
            $params = [
                'nullable' => $column->isNullable(),
                // Default value is not works correctly
                // 'default' => $column->getDataType()?->getDefaultValue($backend),
            ];
            if ($column->getDataType() !== null && $column->getDataType()->getLength($backend) !== null) {
                $params['length'] = $column->getDataType()->getLength($backend);
            }
            try {
                $this->client->updateTableColumnDefinition(
                    $tableId,
                    $column->getName(),
                    $params,
                );
            } catch (ClientException $e) {
                throw new InvalidOutputException($e->getMessage(), $e->getCode(), $e);
            }
        }
    }
}
