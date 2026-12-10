<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\Storage;

use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\Storage\TableInfo;
use Keboola\OutputMapping\Storage\TablePolicyTagModifier;
use Keboola\StorageApi\Client;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApiBranch\ClientWrapper;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class TablePolicyTagModifierTest extends TestCase
{
    private const TABLE_ID = 'out.c-main.customers';
    private const TAG_A = 'projects/test-project/locations/eu/taxonomies/1/policyTags/11';
    private const TAG_B = 'projects/test-project/locations/eu/taxonomies/1/policyTags/12';

    public function testMissingAndDifferentTagsAreSetInOneRequest(): void
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::once())
            ->method('updateTableDefinition')
            ->with(
                self::TABLE_ID,
                [
                    'columns' => [
                        ['name' => 'email', 'policyTag' => self::TAG_A],
                        ['name' => 'phone', 'policyTag' => self::TAG_A],
                    ],
                ],
            )
            ->willReturn([]);

        $this->createModifier($client)->updatePolicyTags(
            $this->createTableInfo(['id' => null, 'email' => null, 'phone' => self::TAG_B]),
            ['email' => self::TAG_A, 'phone' => self::TAG_A],
        );
    }

    public function testMatchingTagIsNotSent(): void
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::never())->method('updateTableDefinition');

        $this->createModifier($client)->updatePolicyTags(
            $this->createTableInfo(['email' => self::TAG_A]),
            ['email' => self::TAG_A],
        );
    }

    public function testColumnMissingFromTheMapKeepsItsTag(): void
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::once())
            ->method('updateTableDefinition')
            // only the configured column is sent - a tag is never removed, so nothing names "phone"
            ->with(self::TABLE_ID, ['columns' => [['name' => 'email', 'policyTag' => self::TAG_A]]])
            ->willReturn([]);

        $this->createModifier($client)->updatePolicyTags(
            $this->createTableInfo(['email' => null, 'phone' => self::TAG_B]),
            ['email' => self::TAG_A],
        );
    }

    public function testColumnIsMatchedCaseInsensitivelyAndSentWithItsTableName(): void
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::once())
            ->method('updateTableDefinition')
            ->with(self::TABLE_ID, ['columns' => [['name' => 'Email', 'policyTag' => self::TAG_A]]])
            ->willReturn([]);

        $this->createModifier($client)->updatePolicyTags(
            $this->createTableInfo(['Email' => null]),
            ['email' => self::TAG_A],
        );
    }

    public function testColumnNotInTheTableIsUserError(): void
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::never())->method('updateTableDefinition');

        $this->expectException(InvalidOutputException::class);
        $this->expectExceptionMessage(
            'Table "out.c-main.customers": column(s) "emial" in "policy_tags" are not in the table. Declare them ' .
            'in "schema" or "columns" to add them with their policy tag.',
        );

        $this->createModifier($client)->updatePolicyTags(
            $this->createTableInfo(['email' => null]),
            ['emial' => self::TAG_A, 'email' => self::TAG_A],
        );
    }

    public function testEmptyMapDoesNothing(): void
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::never())->method('updateTableDefinition');

        $this->createModifier($client)->updatePolicyTags($this->createTableInfo(['email' => null]), []);
    }

    public function testStorageRefusalIsUserError(): void
    {
        $client = $this->createMock(Client::class);
        $client->method('updateTableDefinition')->willThrowException(
            new ClientException('The project cannot read data protected by the policy tag.', 400),
        );

        try {
            $this->createModifier($client)->updatePolicyTags(
                $this->createTableInfo(['email' => null]),
                ['email' => self::TAG_A],
            );
            self::fail('A refused tag must fail the output mapping.');
        } catch (InvalidOutputException $e) {
            self::assertSame(
                'Cannot set policy tags of table "out.c-main.customers": ' .
                'The project cannot read data protected by the policy tag.',
                $e->getMessage(),
            );
            self::assertSame(400, $e->getCode());
        }
    }

    public function testFailedStorageJobIsUserError(): void
    {
        $client = $this->createMock(Client::class);
        // the client reports a failed asynchronous job without an HTTP status
        $client->method('updateTableDefinition')->willThrowException(
            new ClientException('Applying the policy tags failed.', null, null, 'storage.policyTags.assignmentFailed'),
        );

        $this->expectException(InvalidOutputException::class);
        $this->expectExceptionMessage(
            'Cannot set policy tags of table "out.c-main.customers": Applying the policy tags failed.',
        );

        $this->createModifier($client)->updatePolicyTags(
            $this->createTableInfo(['email' => null]),
            ['email' => self::TAG_A],
        );
    }

    public function testStorageServerErrorStaysApplicationError(): void
    {
        $client = $this->createMock(Client::class);
        $client->method('updateTableDefinition')->willThrowException(
            new ClientException('Data Catalog did not answer.', 502),
        );

        $this->expectException(ClientException::class);
        $this->expectExceptionCode(502);

        $this->createModifier($client)->updatePolicyTags(
            $this->createTableInfo(['email' => null]),
            ['email' => self::TAG_A],
        );
    }

    private function createModifier(Client&MockObject $client): TablePolicyTagModifier
    {
        $clientWrapper = $this->createMock(ClientWrapper::class);
        $clientWrapper->method('getTableAndFileStorageClient')->willReturn($client);

        return new TablePolicyTagModifier($clientWrapper, new NullLogger());
    }

    /**
     * @param array<string, string|null> $columnTags tag of each column of the table, null for none
     */
    private function createTableInfo(array $columnTags): TableInfo
    {
        $definitionColumns = [];
        foreach ($columnTags as $name => $policyTag) {
            $definition = ['type' => 'STRING', 'nullable' => true];
            if ($policyTag !== null) {
                $definition['policyTag'] = $policyTag;
            }
            $definitionColumns[] = ['name' => $name, 'definition' => $definition];
        }

        return new TableInfo([
            'id' => self::TABLE_ID,
            'isTyped' => true,
            'primaryKey' => [],
            'columns' => array_keys($columnTags),
            'definition' => ['columns' => $definitionColumns],
        ]);
    }
}
