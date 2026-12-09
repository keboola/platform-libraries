<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\PolicyTags;

use Keboola\Datatype\Definition\BaseType;
use Keboola\Datatype\Definition\Bigquery;
use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\OutputMappingSettings;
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

    private function getRowsCount(): int
    {
        $preview = $this->clientWrapper->getTableAndFileStorageClient()->getTableDataPreview($this->getTableId());

        // the first line is the header
        return count(explode("\n", trim($preview))) - 1;
    }
}
