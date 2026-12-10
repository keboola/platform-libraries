<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\Writer\Table\TableDefinition;

use Keboola\Datatype\Definition\GenericStorage;
use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\Mapping\MappingFromConfigurationSchemaColumn;
use Keboola\OutputMapping\Writer\Table\TableDefinition\TableDefinition;
use Keboola\OutputMapping\Writer\Table\TableDefinition\TableDefinitionColumnFactory;
use Keboola\OutputMapping\Writer\Table\TableDefinition\TableDefinitionFromColumns;
use Keboola\OutputMapping\Writer\Table\TableDefinitionFromSchema\TableDefinitionFromSchema;
use PHPUnit\Framework\TestCase;

class TableDefinitionPolicyTagsTest extends TestCase
{
    private const TAG_EMAIL = 'projects/test-project/locations/eu/taxonomies/1/policyTags/11';

    public function testUntypedColumnGetsDefinitionWithOnlyTheTag(): void
    {
        $tableDefinition = new TableDefinitionFromColumns('testTable', ['id', 'email'], ['id']);
        $tableDefinition->setPolicyTags(['email' => self::TAG_EMAIL]);

        self::assertSame(
            [
                'name' => 'testTable',
                'primaryKeysNames' => ['id'],
                'columns' => [
                    ['name' => 'id'],
                    ['name' => 'email', 'definition' => ['policyTag' => self::TAG_EMAIL]],
                ],
            ],
            $tableDefinition->getRequestData(),
        );
    }

    public function testTagIsMatchedToColumnCaseInsensitively(): void
    {
        $tableDefinition = new TableDefinitionFromColumns('testTable', ['Email'], []);
        $tableDefinition->setPolicyTags(['email' => self::TAG_EMAIL]);

        self::assertSame(
            [['name' => 'Email', 'definition' => ['policyTag' => self::TAG_EMAIL]]],
            $tableDefinition->getRequestData()['columns'],
        );
    }

    public function testTagIsAddedToSchemaColumn(): void
    {
        $tableDefinition = new TableDefinitionFromSchema(
            'testTable',
            [
                new MappingFromConfigurationSchemaColumn([
                    'name' => 'email',
                    'data_type' => ['base' => ['type' => 'STRING']],
                ]),
            ],
            'bigquery',
        );
        $tableDefinition->setPolicyTags(['email' => self::TAG_EMAIL]);

        $column = $tableDefinition->getRequestData()['columns'][0];
        self::assertSame('email', $column['name']);
        self::assertSame(self::TAG_EMAIL, $column['definition']['policyTag']);
        // the type of the column stays as the schema declared it
        self::assertSame('STRING', $column['basetype']);
    }

    public function testTagIsAddedToNativeTypedColumn(): void
    {
        $tableDefinition = new TableDefinition(new TableDefinitionColumnFactory([], 'bigquery', false));
        $tableDefinition->setTableName('testTable');
        $tableDefinition->addColumn('email', (new GenericStorage('STRING'))->toMetadata());
        $tableDefinition->setPolicyTags(['email' => self::TAG_EMAIL]);

        $column = $tableDefinition->getRequestData()['columns'][0];
        self::assertSame(self::TAG_EMAIL, $column['definition']['policyTag']);
    }

    public function testTagOfUnknownColumnIsUserError(): void
    {
        $tableDefinition = new TableDefinitionFromColumns('testTable', ['id', 'email'], []);
        $tableDefinition->setPolicyTags(['emial' => self::TAG_EMAIL]);

        $this->expectException(InvalidOutputException::class);
        $this->expectExceptionMessage(
            'Table "testTable": column(s) "emial" in "policy_tags" are not among the columns of the table.',
        );
        $tableDefinition->getRequestData();
    }

    public function testNoTagsLeaveThePayloadUntouched(): void
    {
        $tableDefinition = new TableDefinitionFromColumns('testTable', ['id'], []);
        $tableDefinition->setPolicyTags([]);

        self::assertSame(
            ['name' => 'testTable', 'primaryKeysNames' => [], 'columns' => [['name' => 'id']]],
            $tableDefinition->getRequestData(),
        );
    }
}
