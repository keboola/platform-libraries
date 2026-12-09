<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Writer\Table\TableDefinitionFromSchema;

use Keboola\OutputMapping\Mapping\MappingFromConfigurationSchemaColumn;
use Keboola\OutputMapping\Writer\Table\TableDefinition\TableDefinitionDescriptionsTrait;
use Keboola\OutputMapping\Writer\Table\TableDefinition\TableDefinitionLayoutTrait;
use Keboola\OutputMapping\Writer\Table\TableDefinition\TableDefinitionPolicyTagsTrait;
use Keboola\OutputMapping\Writer\Table\TableDefinitionInterface;
use Keboola\OutputMapping\Writer\Table\TableDefinitionWithLayoutInterface;
use Keboola\OutputMapping\Writer\Table\TableDefinitionWithPolicyTagsInterface;

class TableDefinitionFromSchema implements
    TableDefinitionInterface,
    TableDefinitionWithLayoutInterface,
    TableDefinitionWithPolicyTagsInterface
{
    use TableDefinitionDescriptionsTrait;
    use TableDefinitionLayoutTrait;
    use TableDefinitionPolicyTagsTrait;

    private array $primaryKeys = [];

    private array $columns = [];

    public function __construct(readonly private string $tableName, array $columns, string $backend)
    {
        foreach ($columns as $column) {
            $this->addColumn($column, $backend);
        }
    }

    public function addColumn(MappingFromConfigurationSchemaColumn $column, string $backend): void
    {
        if ($column->isPrimaryKey() && !in_array($column->getName(), $this->primaryKeys)) {
            $this->primaryKeys[] = $column->getName();
        }

        $tableDefinitionColumn = new TableDefinitionFromSchemaColumn($column, $backend);
        $this->columns[] = $tableDefinitionColumn->getRequestData();
    }

    public function getRequestData(): array
    {
        return $this->withLayout($this->withPolicyTags($this->withDescriptions([
            'name' => $this->tableName,
            'primaryKeysNames' => $this->primaryKeys,
            'columns' => $this->columns,
        ])));
    }

    public function getTableName(): string
    {
        return $this->tableName;
    }
}
