<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\PolicyTags;

use Generator;
use Keboola\Datatype\Definition\BaseType;
use Keboola\Datatype\Definition\Bigquery;
use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\OutputMappingSettings;
use Keboola\OutputMapping\Storage\TableInfo;
use Keboola\OutputMapping\Storage\TablePolicyTagModifier;
use Keboola\OutputMapping\SystemMetadata;
use Keboola\OutputMapping\Tests\AbstractTestCase;
use Keboola\OutputMapping\Tests\Needs\NeedsEmptyBigqueryOutputBucket;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use PHPUnit\Util\Test;

/**
 * Runs against a project on a BigQuery backend with policy-tag assignment enabled. It needs:
 * - POLICY_TAGS_STORAGE_API_URL and POLICY_TAGS_STORAGE_API_TOKEN of such a project;
 * - POLICY_TAG_A and POLICY_TAG_B, two tags of the backend's taxonomy the project can read.
 * Without them every test is skipped. The tags and the project are never printed: they identify internal
 * resources.
 */
class PolicyTagsBigQueryTest extends AbstractTestCase
{
    private const ENV_URL = 'POLICY_TAGS_STORAGE_API_URL';
    private const ENV_TOKEN = 'POLICY_TAGS_STORAGE_API_TOKEN';
    private const ENV_TAG_A = 'POLICY_TAG_A';
    private const ENV_TAG_B = 'POLICY_TAG_B';

    private const SOURCE = 'policyTags.csv';
    private const TABLE_NAME = 'policyTags';

    // well-formed, but outside the taxonomy configured for any backend
    private const TAG_OUTSIDE_TAXONOMY = 'projects/outside-taxonomy/locations/us/taxonomies/1/policyTags/1';

    private string $tagA;
    private string $tagB;

    public function setUp(): void
    {
        foreach ([self::ENV_URL, self::ENV_TOKEN, self::ENV_TAG_A, self::ENV_TAG_B] as $env) {
            if ((string) getenv($env) === '') {
                self::markTestSkipped(sprintf('Environment variable "%s" is not set.', $env));
            }
        }
        $this->tagA = (string) getenv(self::ENV_TAG_A);
        $this->tagB = (string) getenv(self::ENV_TAG_B);

        parent::setUp();
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testNewTableWithSchemaIsCreatedTagged(): void
    {
        $this->writeCsv(withEmail: true);

        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: true),
            'policy_tags' => ['email' => $this->tagA],
        ]);

        self::assertTrue($this->hasTag('email', $this->tagA), 'The column "email" is not protected by tag A.');
        self::assertNull($this->getTag('id'));
        self::assertSame(2, $this->getRowsCount());
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testNewTableWithoutSchemaIsCreatedTagged(): void
    {
        // no `schema` and no `columns`: the table is created by the asynchronous create from the file
        $this->writeCsv(withEmail: true, withHeader: true);

        $this->runOutputMapping(
            [
                'source' => self::SOURCE,
                'destination' => $this->getTableId(),
                'policy_tags' => ['email' => $this->tagA],
            ],
            OutputMappingSettings::DATA_TYPES_SUPPORT_NONE,
        );

        self::assertTrue($this->hasTag('email', $this->tagA), 'The column "email" is not protected by tag A.');
        self::assertSame(2, $this->getRowsCount());
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testAddedColumnIsTagged(): void
    {
        $this->writeCsv(withEmail: false);
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: false),
        ]);

        $this->writeCsv(withEmail: true);
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: true),
            'incremental' => true,
            'policy_tags' => ['email' => $this->tagA],
        ]);

        self::assertTrue($this->hasTag('email', $this->tagA), 'The added column "email" is not protected.');
        // the incremental load deduplicates on the primary key "id": the second run updates both rows
        self::assertSame(2, $this->getRowsCount());
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testDifferentTagIsReplaced(): void
    {
        $this->createTableTaggedWithA();

        $this->writeCsv(withEmail: true);
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: true),
            'policy_tags' => ['email' => $this->tagB],
        ]);

        self::assertTrue($this->hasTag('email', $this->tagB), 'The tag of the column "email" was not replaced.');
        self::assertTrue($this->hasReplacedTagWarning($this->tagA), 'The log does not name the replaced tag.');
    }

    /**
     * The table detail holds the state Storage last recorded, which can differ from the table. The modifier gets
     * such a detail here, while the table itself carries tag B.
     *
     * @dataProvider provideRecordedStates
     */
    #[NeedsEmptyBigqueryOutputBucket]
    public function testConfiguredTagIsAppliedWhateverTheRecordedState(bool $recordedAsConfigured): void
    {
        $this->createTableTaggedWithA();
        $client = $this->clientWrapper->getTableAndFileStorageClient();
        $client->updateTableDefinition(
            $this->getTableId(),
            ['columns' => [['name' => 'email', 'policyTag' => $this->tagB]]],
        );
        self::assertTrue($this->hasTag('email', $this->tagB), 'The table was not prepared with tag B.');

        $table = $client->getTable($this->getTableId());
        foreach ($table['definition']['columns'] as $index => $column) {
            if ($column['name'] !== 'email') {
                continue;
            }
            unset($table['definition']['columns'][$index]['definition']['policyTag']);
            if ($recordedAsConfigured) {
                $table['definition']['columns'][$index]['definition']['policyTag'] = $this->tagA;
            }
        }

        (new TablePolicyTagModifier($this->clientWrapper, $this->testLogger))
            ->updatePolicyTags(new TableInfo($table), ['email' => $this->tagA]);

        self::assertTrue($this->hasTag('email', $this->tagA), 'The configured tag was not applied.');
        self::assertTrue($this->hasReplacedTagWarning($this->tagB), 'The log does not name the replaced tag.');
    }

    public function provideRecordedStates(): Generator
    {
        yield 'recorded tag equals the configured one' => [true];
        yield 'no recorded tag' => [false];
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testUnchangedTagIsNotReportedAsAChange(): void
    {
        $this->createTableTaggedWithA();

        // the answer output mapping relies on: a column whose tag does not change is not marked as changed
        $client = $this->clientWrapper->getTableAndFileStorageClient();
        $job = $client->apiPutJson(
            sprintf('tables/%s/definition', $this->getTableId()),
            ['columns' => [['name' => 'email', 'policyTag' => $this->tagA]]],
            false,
        );
        self::assertIsArray($job);
        self::assertIsArray($job['operationParams']['columns'] ?? null);
        self::assertSame([], array_filter(array_column($job['operationParams']['columns'], 'policyTagSet')));
        $client->waitForJob($job['id']);

        $this->testHandler->clear();
        $this->writeCsv(withEmail: true);
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: true),
            'policy_tags' => ['email' => $this->tagA],
        ]);

        self::assertTrue($this->hasTag('email', $this->tagA), 'The tag of the column "email" did not stay.');
        self::assertFalse($this->testHandler->hasInfoThatContains('Policy tags of column(s)'));
        self::assertFalse($this->testHandler->hasWarningThatContains('policy tag'));
        self::assertSame(2, $this->getRowsCount());
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testColumnRemovedFromTheMapKeepsItsTag(): void
    {
        $this->createTableTaggedWithA();

        $this->writeCsv(withEmail: true);
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: true),
        ]);

        self::assertTrue($this->hasTag('email', $this->tagA), 'The tag of the column "email" was removed.');
        self::assertSame(2, $this->getRowsCount());
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testConfigurationWithoutTheKeyTagsNothing(): void
    {
        $this->writeCsv(withEmail: true);

        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: true),
        ]);

        self::assertNull($this->getTag('email'));
        self::assertNull($this->getTag('id'));
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testColumnNotInTheTableFailsBeforeTheLoad(): void
    {
        $this->createTableTaggedWithA();

        $this->writeCsv(withEmail: true);
        try {
            $this->runOutputMapping([
                'source' => self::SOURCE,
                'destination' => $this->getTableId(),
                'schema' => $this->getSchema(withEmail: true),
                'incremental' => true,
                'policy_tags' => ['emial' => $this->tagA],
            ]);
            self::fail('A tag of a column the table does not have must fail the output mapping.');
        } catch (InvalidOutputException $e) {
            self::assertStringContainsString(
                'column(s) "emial" in "policy_tags" are not in the table',
                $e->getMessage(),
            );
        }

        // nothing was loaded
        self::assertSame(2, $this->getRowsCount());
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testTagOutsideTheTaxonomyFailsTheCreate(): void
    {
        $this->writeCsv(withEmail: true);

        try {
            $this->runOutputMapping([
                'source' => self::SOURCE,
                'destination' => $this->getTableId(),
                'schema' => $this->getSchema(withEmail: true),
                'policy_tags' => ['email' => self::TAG_OUTSIDE_TAXONOMY],
            ]);
            self::fail('A tag Storage refuses must fail the output mapping.');
        } catch (InvalidOutputException $e) {
            self::assertStringContainsString(
                sprintf('Cannot create table "%s" definition in Storage API', self::TABLE_NAME),
                $e->getMessage(),
            );
        }

        // nothing was created, so nothing was loaded
        self::assertFalse($this->clientWrapper->getTableAndFileStorageClient()->tableExists($this->getTableId()));
    }

    #[NeedsEmptyBigqueryOutputBucket]
    public function testTagOutsideTheTaxonomyFailsBeforeLoadingAnExistingTable(): void
    {
        $this->writeCsv(withEmail: true);
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: true),
        ]);

        try {
            $this->runOutputMapping([
                'source' => self::SOURCE,
                'destination' => $this->getTableId(),
                'schema' => $this->getSchema(withEmail: true),
                'incremental' => true,
                'policy_tags' => ['email' => self::TAG_OUTSIDE_TAXONOMY],
            ]);
            self::fail('A tag Storage refuses must fail the output mapping.');
        } catch (InvalidOutputException $e) {
            self::assertStringContainsString(
                sprintf('Cannot set policy tags of table "%s"', $this->getTableId()),
                $e->getMessage(),
            );
        }

        self::assertNull($this->getTag('email'));
        self::assertSame(2, $this->getRowsCount());
    }

    /**
     * A typed column declared by its base type alone is added with the definition Storage derives from the base
     * type, so it carries the tag from the start. Its definition must be the one an untagged add produces.
     */
    #[NeedsEmptyBigqueryOutputBucket]
    public function testColumnAddedByBaseTypeGetsTheSameTypeAndTheTag(): void
    {
        $untaggedTableId = $this->emptyBigqueryOutputBucketId . '.policyTagsUntagged';
        foreach ([$untaggedTableId, $this->getTableId()] as $tableId) {
            $this->writeCsv(withEmail: false);
            $this->runOutputMapping([
                'source' => self::SOURCE,
                'destination' => $tableId,
                'schema' => $this->getSchema(withEmail: false),
            ]);
        }

        $schemaWithScore = $this->getSchema(withEmail: false);
        $schemaWithScore[] = ['name' => 'score', 'data_type' => ['base' => ['type' => BaseType::INTEGER]]];
        file_put_contents(
            $this->temp->getTmpFolder() . '/upload/' . self::SOURCE,
            "\"3\",\"carol\",\"7\"\n",
        );
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $untaggedTableId,
            'schema' => $schemaWithScore,
            'incremental' => true,
        ]);
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $schemaWithScore,
            'incremental' => true,
            'policy_tags' => ['score' => $this->tagA],
        ]);

        self::assertTrue($this->hasTag('score', $this->tagA), 'The added column "score" is not protected.');
        $tagged = $this->getColumnDefinition($this->getTableId(), 'score');
        $untagged = $this->getColumnDefinition($untaggedTableId, 'score');
        unset($tagged['policyTag'], $tagged['policyTagDisplayName']);
        foreach (['type', 'length', 'nullable', 'default'] as $attribute) {
            self::assertSame(
                $untagged[$attribute] ?? null,
                $tagged[$attribute] ?? null,
                sprintf('The tagged column differs from the untagged one in "%s".', $attribute),
            );
        }
        self::assertSame(3, $this->getRowsCount());
    }

    protected function initClient(?string $branchId = null): void
    {
        $clientOptions = (new ClientOptions())
            ->setUrl((string) getenv(self::ENV_URL))
            ->setToken((string) getenv(self::ENV_TOKEN))
            ->setAuthType(AuthType::STORAGE_TOKEN)
            ->setBranchId($branchId)
            ->setBackoffMaxTries(1)
            ->setJobPollRetryDelay(function () {
                return 1;
            })
            ->setUserAgent(implode('::', Test::describe($this)));
        $this->clientWrapper = new ClientWrapper($clientOptions);
    }

    private function createTableTaggedWithA(): void
    {
        $this->writeCsv(withEmail: true);
        $this->runOutputMapping([
            'source' => self::SOURCE,
            'destination' => $this->getTableId(),
            'schema' => $this->getSchema(withEmail: true),
            'policy_tags' => ['email' => $this->tagA],
        ]);
        self::assertTrue($this->hasTag('email', $this->tagA), 'The table was not created tagged.');
    }

    /**
     * @return string[] ids of the finished load jobs
     */
    private function runOutputMapping(
        array $config,
        string $dataTypeSupport = OutputMappingSettings::DATA_TYPES_SUPPORT_AUTHORITATIVE,
    ): array {
        $tableQueue = $this->getTableLoader(logger: $this->testLogger)->uploadTables(
            configuration: new OutputMappingSettings(
                configuration: ['mapping' => [$config]],
                sourcePathPrefix: 'upload',
                storageApiToken: $this->clientWrapper->getToken(),
                isFailedJob: false,
                dataTypeSupport: $dataTypeSupport,
            ),
            systemMetadata: new SystemMetadata(['componentId' => 'foo']),
        );

        return $tableQueue->waitForAll();
    }

    private function writeCsv(bool $withEmail, bool $withHeader = false): void
    {
        $lines = [];
        if ($withHeader) {
            $lines[] = $withEmail ? '"id","name","email"' : '"id","name"';
        }
        $lines[] = $withEmail ? '"1","alice","alice@example.com"' : '"1","alice"';
        $lines[] = $withEmail ? '"2","bob","bob@example.com"' : '"2","bob"';
        file_put_contents(
            $this->temp->getTmpFolder() . '/upload/' . self::SOURCE,
            implode("\n", $lines) . "\n",
        );
    }

    private function getSchema(bool $withEmail): array
    {
        $schema = [
            [
                'name' => 'id',
                'data_type' => [
                    'base' => ['type' => BaseType::INTEGER],
                    'bigquery' => ['type' => Bigquery::TYPE_INT64],
                ],
                'nullable' => false,
                'primary_key' => true,
            ],
            [
                'name' => 'name',
                'data_type' => [
                    'base' => ['type' => BaseType::STRING],
                    'bigquery' => ['type' => Bigquery::TYPE_STRING],
                ],
            ],
        ];
        if ($withEmail) {
            $schema[] = [
                'name' => 'email',
                'data_type' => [
                    'base' => ['type' => BaseType::STRING],
                    'bigquery' => ['type' => Bigquery::TYPE_STRING],
                ],
            ];
        }
        return $schema;
    }

    private function getTableId(): string
    {
        return $this->emptyBigqueryOutputBucketId . '.' . self::TABLE_NAME;
    }

    private function getTag(string $columnName): ?string
    {
        $table = $this->clientWrapper->getTableAndFileStorageClient()->getTable($this->getTableId());
        foreach ($table['definition']['columns'] ?? [] as $column) {
            if (strcasecmp((string) $column['name'], $columnName) === 0) {
                return $column['definition']['policyTag'] ?? null;
            }
        }
        self::fail(sprintf('The table has no column "%s".', $columnName));
    }

    /**
     * Compares without printing the tag: a failure message must not reveal the resource name.
     */
    private function hasTag(string $columnName, string $expectedTag): bool
    {
        return $this->getTag($columnName) === $expectedTag;
    }

    /**
     * Compares without printing the tag, see hasTag().
     */
    private function hasReplacedTagWarning(string $replacedTag): bool
    {
        return $this->testHandler->hasWarningThatContains(sprintf(
            'Replaced the policy tag of column "email" of table "%s": "%s" is now',
            $this->getTableId(),
            $replacedTag,
        ));
    }

    private function getColumnDefinition(string $tableId, string $columnName): array
    {
        $table = $this->clientWrapper->getTableAndFileStorageClient()->getTable($tableId);
        foreach ($table['definition']['columns'] ?? [] as $column) {
            if (strcasecmp((string) $column['name'], $columnName) === 0) {
                return $column['definition'] ?? [];
            }
        }
        self::fail(sprintf('The table has no column "%s".', $columnName));
    }

    private function getRowsCount(): int
    {
        $preview = $this->clientWrapper->getTableAndFileStorageClient()->getTableDataPreview($this->getTableId());

        // the first line is the header
        return count(explode("\n", trim($preview))) - 1;
    }
}
