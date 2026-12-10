<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\PolicyTags;

use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\OutputMappingSettings;
use Keboola\OutputMapping\SystemMetadata;
use Keboola\OutputMapping\Tests\AbstractTestCase;
use Keboola\OutputMapping\Tests\Needs\NeedsEmptyOutputBucket;

/**
 * The library sends a policy tag on every backend and relies on Storage to refuse it where tags cannot be
 * assigned. This pins that refusal on a Snowflake project: the job fails and no table is created.
 */
class PolicyTagsSnowflakeTest extends AbstractTestCase
{
    private const SOURCE = 'policyTags.csv';
    private const TABLE_NAME = 'policyTags';
    private const TAG = 'projects/test-project/locations/us/taxonomies/1/policyTags/1';
    // Storage refuses the tag either in the policy-tag gate ("Policy tags cannot be assigned ...") or, on create
    // from a definition, already in the request validation ("columns[0][definition][policyTag]: This field was not
    // expected."). Both are refusals: the job fails and no table is created.
    private const REFUSAL_PATTERN = '/Policy tags cannot be assigned|\\[definition\\]\\[policyTag\\]/';

    #[NeedsEmptyOutputBucket]
    public function testTagOnCreateFromDefinitionIsRefused(): void
    {
        $this->writeCsv(withHeader: false);
        // the columns come from the manifest: with the slicing feature they are accepted from there only
        file_put_contents(
            $this->temp->getTmpFolder() . '/upload/' . self::SOURCE . '.manifest',
            (string) json_encode(['columns' => ['id', 'email']]),
        );

        $this->assertRefused();
    }

    #[NeedsEmptyOutputBucket]
    public function testTagOnAsynchronousCreateIsRefused(): void
    {
        // no columns anywhere: the table would be created by the asynchronous create from the file
        $this->writeCsv(withHeader: true);

        $this->assertRefused();
    }

    private function assertRefused(): void
    {
        try {
            $this->getTableLoader(logger: $this->testLogger)->uploadTables(
                configuration: new OutputMappingSettings(
                    configuration: ['mapping' => [[
                        'source' => self::SOURCE,
                        'destination' => $this->getTableId(),
                        'policy_tags' => ['email' => self::TAG],
                    ]]],
                    sourcePathPrefix: 'upload',
                    storageApiToken: $this->clientWrapper->getToken(),
                    isFailedJob: false,
                    dataTypeSupport: OutputMappingSettings::DATA_TYPES_SUPPORT_NONE,
                ),
                systemMetadata: new SystemMetadata(['componentId' => 'foo']),
            )->waitForAll();
            self::fail('Storage must refuse a policy tag on a Snowflake bucket.');
        } catch (InvalidOutputException $e) {
            self::assertMatchesRegularExpression(self::REFUSAL_PATTERN, $e->getMessage());
        }

        self::assertFalse($this->clientWrapper->getTableAndFileStorageClient()->tableExists($this->getTableId()));
    }

    private function writeCsv(bool $withHeader): void
    {
        $lines = $withHeader ? ['"id","email"'] : [];
        $lines[] = '"1","alice@example.com"';
        file_put_contents(
            $this->temp->getTmpFolder() . '/upload/' . self::SOURCE,
            implode("\n", $lines) . "\n",
        );
    }

    private function getTableId(): string
    {
        return $this->emptyOutputBucketId . '.' . self::TABLE_NAME;
    }
}
