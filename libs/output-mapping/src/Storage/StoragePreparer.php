<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Storage;

use Keboola\OutputMapping\Mapping\MappingFromProcessedConfiguration;
use Keboola\OutputMapping\Mapping\MappingStorageSources;
use Keboola\OutputMapping\SystemMetadata;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApiBranch\ClientWrapper;
use Psr\Log\LoggerInterface;

class StoragePreparer
{
    private readonly TablePolicyTagModifier $policyTagModifier;

    public function __construct(
        readonly private ClientWrapper $clientWrapper,
        readonly private LoggerInterface $logger,
        readonly private bool $hasNewNativeTypeFeature,
        readonly private bool $hasBigQueryNativeTypesFeature,
        ?TablePolicyTagModifier $policyTagModifier = null,
    ) {
        $this->policyTagModifier = $policyTagModifier ?? new TablePolicyTagModifier($clientWrapper, $logger);
    }

    public function prepareStorageBucketAndTable(
        MappingFromProcessedConfiguration $processedSource,
        SystemMetadata $systemMetadata,
        TableChangesStore $tableChangesStore,
    ): MappingStorageSources {
        $bucketCreator = new BucketCreator($this->clientWrapper);
        $destinationBucket = $bucketCreator->ensureDestinationBucket(
            $processedSource->getDestination(),
            $systemMetadata,
        );

        $destinationTableInfo = $this->getDestinationTableInfoIfExists(
            $processedSource->getDestination()->getTableId(),
        );

        if ($destinationTableInfo !== null) {
            if ($this->hasNewNativeTypeFeature && $processedSource->getSchema()) {
                $tableStructureModifier = new TableStructureModifierFromSchema($this->clientWrapper, $this->logger);
                $tableStructureModifier->updateTableStructure(
                    $destinationBucket,
                    $destinationTableInfo,
                    $tableChangesStore,
                    $processedSource->getPolicyTags(),
                );
            } else {
                $tableStructureModifier = new TableStructureModifier($this->clientWrapper, $this->logger);
                $tableStructureModifier->updateTableStructure(
                    $destinationBucket,
                    $destinationTableInfo,
                    $processedSource,
                    $processedSource->getDestination(),
                    NativeTypeDecisionHelper::shouldEnforceBaseTypes(
                        $this->hasBigQueryNativeTypesFeature,
                        $destinationBucket->backend,
                    ),
                );
            }

            $policyTags = $processedSource->getPolicyTags();
            if ($policyTags !== []) {
                // Read the table again: the structure change above may have added columns. The tags are applied
                // before the load, so no row of the table is ever stored unprotected.
                $tableWithNewColumns = $this->getDestinationTableInfoIfExists(
                    $processedSource->getDestination()->getTableId(),
                );
                if ($tableWithNewColumns !== null) {
                    $this->policyTagModifier->updatePolicyTags($tableWithNewColumns, $policyTags);
                }
            }

            $tableDataModifier = new TableDataModifier($this->clientWrapper);
            $tableDataModifier->updateTableData(
                $processedSource,
                $processedSource->getDestination(),
            );

            $destinationTableInfo = $this->getDestinationTableInfoIfExists(
                $processedSource->getDestination()->getTableId(),
            );

            if ($destinationTableInfo !== null) {
                // The description of a table which already exists is only updated when it is system-managed.
                // Descriptions of tables created by this run are stored once the load finishes, see TableLoader.
                $descriptions = TableDescription::createFromMapping($processedSource);
                if (!$descriptions->isEmpty()) {
                    $descriptionModifier = new TableDescriptionModifier($this->clientWrapper, $this->logger);
                    $descriptionModifier->updateDescriptions($destinationTableInfo, $descriptions);
                }
            }
        }

        return new MappingStorageSources($destinationBucket, $destinationTableInfo);
    }

    private function getDestinationTableInfoIfExists(string $tableId): ?TableInfo
    {
        try {
            return new TableInfo($this->clientWrapper->getTableAndFileStorageClient()->getTable($tableId));
        } catch (ClientException $e) {
            if ($e->getCode() !== 404) {
                throw $e;
            }
        }

        return null;
    }
}
