<?php

declare(strict_types=1);

namespace Keboola\OutputMapping;

use Keboola\OutputMapping\Configuration\Table\Webalizer;
use Keboola\OutputMapping\DeferredTasks\LoadTableQueue;
use Keboola\OutputMapping\DeferredTasks\TableWriter\DirectGrantMetadataRefreshTask;
use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\Exception\InvalidTableStructureException;
use Keboola\OutputMapping\Exception\TableNotFoundException;
use Keboola\OutputMapping\Mapping\MappingFromProcessedConfiguration;
use Keboola\OutputMapping\Mapping\MappingFromRawConfigurationAndPhysicalDataWithManifest;
use Keboola\OutputMapping\Staging\StrategyFactory;
use Keboola\OutputMapping\Storage\StoragePreparer;
use Keboola\OutputMapping\Storage\TableChangesStore;
use Keboola\OutputMapping\Storage\TableDescription;
use Keboola\OutputMapping\Storage\TablePolicyTagModifier;
use Keboola\OutputMapping\Storage\TableStructureValidatorFactory;
use Keboola\OutputMapping\Writer\Helper\Path;
use Keboola\OutputMapping\Writer\Table\BranchResolver;
use Keboola\OutputMapping\Writer\Table\MetadataSetter;
use Keboola\OutputMapping\Writer\Table\SlicerDecider;
use Keboola\OutputMapping\Writer\Table\Strategy\SqlWorkspaceTableStrategy;
use Keboola\OutputMapping\Writer\Table\StrategyInterface;
use Keboola\OutputMapping\Writer\Table\TableConfigurationResolver;
use Keboola\OutputMapping\Writer\Table\TableConfigurationValidator;
use Keboola\OutputMapping\Writer\Table\TableHintsConfigurationSchemaResolver;
use Keboola\StorageApiBranch\ClientWrapper;
use LogicException;
use Psr\Log\LoggerInterface;
use Throwable;
use Webmozart\Assert\Assert;

class TableLoader
{
    public function __construct(
        private readonly LoggerInterface $logger,
        private readonly ClientWrapper $clientWrapper,
        private readonly StrategyFactory $strategyFactory,
    ) {
    }

    public function uploadTables(
        OutputMappingSettings $configuration,
        SystemMetadata $systemMetadata,
    ): LoadTableQueue {
        $strategy = $this->strategyFactory->getTableOutputStrategy(
            $configuration,
            $configuration->isFailedJob(),
        );

        // The direct-grant tables are already written by the component, so their metadata must catch up even when
        // the job failed - the refresh is an implicit write_always table. It goes first, so a load task failing to
        // start cannot prevent it.
        $tasks = $this->createDirectGrantMetadataRefreshTasks($strategy);

        if (!$configuration->isFailedJob()
            && $strategy instanceof SqlWorkspaceTableStrategy
            && $strategy->getDirectGrantSourcesWithPolicyTags() !== []
        ) {
            // The component writes a direct-grant table itself, so output mapping cannot tag it before its rows
            // exist. A tag that is not applied must never end in a green job. Failing here, before any table is
            // touched, makes the runner retry the output mapping as a failed job, which still refreshes the
            // metadata of the direct-grant tables.
            throw new InvalidOutputException(sprintf(
                'Output table(s) "%s" have unload_strategy "direct-grant" and "policy_tags". The component writes ' .
                'these tables itself, so output mapping cannot apply the policy tags before the rows are written. ' .
                'Remove "policy_tags" from these tables and set the policy tags through the Storage API.',
                implode('", "', $strategy->getDirectGrantSourcesWithPolicyTags()),
            ));
        }

        try {
            $combinedSources = $this->getCombinedSources($strategy, $configuration);

            if ($configuration->hasSlicingFeature() && $strategy->hasSlicer()) {
                $sourcesForSlicing = (new SlicerDecider($this->logger))->decideSliceFiles($combinedSources);

                $strategy->sliceFiles($sourcesForSlicing, $configuration->getDataTypeSupport());

                $combinedSources = $this->getCombinedSources($strategy, $configuration);
            }
        } catch (Throwable $e) {
            if (!$configuration->isFailedJob()) {
                throw $e;
            }
            $this->logger->warning('Failed to list output tables: ' . $e->getMessage());
            $combinedSources = [];
        }

        /** @var array<string, TableDescription> $createdTableDescriptions */
        $createdTableDescriptions = [];
        $tableConfigurationResolver = new TableConfigurationResolver($this->logger);
        $tableConfigurationValidator = new TableConfigurationValidator($strategy, $configuration);
        $tableColumnsConfigurationHintsResolver = new TableHintsConfigurationSchemaResolver();
        $configWebalizer = new Webalizer(
            $this->clientWrapper->getTableAndFileStorageClient(),
            $this->logger,
            $configuration->hasConnectionWebalizeFeature(),
        );

        // one for the whole run, so its Storage client is created at most once
        $policyTagModifier = new TablePolicyTagModifier($this->clientWrapper, $this->logger);

        foreach ($combinedSources as $combinedSource) {
            $this->logger->info(sprintf('Loading table "%s"', $combinedSource->getSourceName()));

            try {
                $configFromMapping = $combinedSource->getConfiguration() ?
                    $combinedSource->getConfiguration()->asArray() :
                    [];

                $configFromManifest = $combinedSource->getManifest() ?
                    $strategy->readFileManifest($combinedSource->getManifest()) : [];

                $configFromMapping = $configWebalizer->webalize($configFromMapping);
                $configFromManifest = $configWebalizer->webalize($configFromManifest);

                try {
                    $processedConfig = [];
                    $processedConfig = $tableConfigurationResolver->resolveTableConfiguration(
                        $configuration,
                        $combinedSource,
                        $configFromManifest,
                        $configFromMapping,
                        $systemMetadata,
                    );

                    $processedConfig = (new BranchResolver($this->clientWrapper))
                        ->rewriteBranchSource($processedConfig);
                    if ($configuration->getDataTypeSupport() === OutputMappingSettings::DATA_TYPES_SUPPORT_HINTS) {
                        $processedConfig = $tableColumnsConfigurationHintsResolver
                            ->resolveColumnsConfiguration($processedConfig);
                    }

                    $tableConfigurationValidator->validate($combinedSource, $processedConfig);
                } catch (Throwable $e) {
                    if (!$configuration->isFailedJob()) {
                        throw $e;
                    }
                }

                // If it is a failed job, we only want to upload if the table has write_always = true
                if ($configuration->isFailedJob() && empty($processedConfig['write_always'])) {
                    continue;
                }

                $processedSource = new MappingFromProcessedConfiguration($processedConfig, $combinedSource);

                try {
                    $factory = new TableStructureValidatorFactory($this->logger, $this->clientWrapper);
                    $tableStructureValidator = $factory->ensureStructureValidator(
                        $processedSource->getDestination()->getTableId(),
                    );

                    $tableChangesStore = $tableStructureValidator->validate($processedSource->getSchema());
                } catch (TableNotFoundException) {
                    $tableChangesStore = new TableChangesStore();
                    // table not found, we will create it
                } catch (InvalidTableStructureException $e) {
                    throw new InvalidOutputException($e->getMessage(), $e->getCode(), $e);
                }

                $storagePreparer = new StoragePreparer(
                    $this->clientWrapper,
                    $this->logger,
                    $configuration->hasNewNativeTypesFeature(),
                    $configuration->hasBigqueryNativeTypesFeature(),
                    $policyTagModifier,
                );
                $storageSources = $storagePreparer->prepareStorageBucketAndTable(
                    $processedSource,
                    $systemMetadata,
                    $tableChangesStore,
                );

                $loadTableTaskCreator = new LoadTableTaskCreator($this->clientWrapper, $this->logger);
                $loadTableTaskResult = $loadTableTaskCreator->create(
                    $strategy,
                    $processedSource,
                    $storageSources,
                    $configuration,
                    TableDescription::createFromMapping($processedSource),
                );

                $metadataSetter = new MetadataSetter();
                $loadTableTask = $metadataSetter->setTableMetadata(
                    $loadTableTaskResult->getLoadTableTask(),
                    $processedSource,
                    $storageSources,
                    $systemMetadata,
                );

                // Descriptions of a table created through a table definition are already part of the create
                // payload and descriptions of a table which existed before were applied by StoragePreparer. What
                // is left here is the table created by the load job itself, which has no create payload - such a
                // description can only be stored once the load finishes and the table surely exists.
                $descriptionsToStoreAfterLoad = $loadTableTaskResult->getDescriptionsNotEmbeddedInCreatePayload();
                if ($descriptionsToStoreAfterLoad !== null) {
                    $createdTableDescriptions[$descriptionsToStoreAfterLoad->getTableId()] =
                        $descriptionsToStoreAfterLoad;
                }

                $tasks[] = $loadTableTask;
            } catch (Throwable $e) {
                if (!$configuration->isFailedJob()) {
                    throw $e;
                }
                // the failure of the job is what gets reported, the remaining write_always tables are still written
                $this->logger->warning(sprintf(
                    'Failed to load table "%s": %s',
                    $combinedSource->getSourceName(),
                    $e->getMessage(),
                ));
            }
        }

        $tableQueue = new LoadTableQueue(
            $this->clientWrapper,
            $this->logger,
            $tasks,
            $createdTableDescriptions,
        );
        $tableQueue->start();
        $tableQueue->loadCustomVariables(Path::join(
            $strategy->getMetadataStorage()->getPath(),
            dirname(rtrim($configuration->getSourcePathPrefix(), '/')),
            'result.json',
        ));

        return $tableQueue;
    }

    /**
     * Refreshes metadata of the tables written through direct grants without loading any table. Meant for a job
     * which never gets to uploadTables() - e.g. a terminated job - because the component may have changed the
     * direct-grant tables anyway. The returned queue is already started; waiting for it is up to the caller.
     */
    public function refreshDirectGrantMetadata(OutputMappingSettings $configuration): LoadTableQueue
    {
        $strategy = $this->strategyFactory->getTableOutputStrategy(
            $configuration,
            $configuration->isFailedJob(),
        );

        $tableQueue = new LoadTableQueue(
            $this->clientWrapper,
            $this->logger,
            $this->createDirectGrantMetadataRefreshTasks($strategy),
        );
        $tableQueue->start();

        return $tableQueue;
    }

    /**
     * @return DirectGrantMetadataRefreshTask[] the refresh, or nothing when no table is direct-grant
     */
    private function createDirectGrantMetadataRefreshTasks(StrategyInterface $strategy): array
    {
        if (!$strategy->hasDirectGrantUnloadStrategy()) {
            return [];
        }

        if (!$strategy instanceof SqlWorkspaceTableStrategy) {
            throw new LogicException(sprintf(
                'Direct-grant unload strategy is only supported for %s strategy but got %s.',
                SqlWorkspaceTableStrategy::class,
                $strategy::class,
            ));
        }

        foreach ($strategy->getDirectGrantSourcesWithLayout() as $source => $keys) {
            $this->logger->warning(sprintf(
                'Output table "%s" has unload_strategy "direct-grant": output mapping does not create the table ' .
                'and ignores "%s". Create the table with this layout through the Storage API beforehand.',
                $source,
                implode('", "', $keys),
            ));
        }

        foreach ($strategy->getDirectGrantSourcesWithPolicyTags() as $source) {
            // Reached by a failed job and by the refresh alone; a succeeded job fails on this in uploadTables().
            $this->logger->warning(sprintf(
                'Output table "%s" has unload_strategy "direct-grant": output mapping does not write the table ' .
                'and does not apply its "policy_tags". Set the policy tags through the Storage API.',
                $source,
            ));
        }

        return [new DirectGrantMetadataRefreshTask((int) $strategy->getDataStorage()->getWorkspaceId())];
    }

    /**
     * @return MappingFromRawConfigurationAndPhysicalDataWithManifest[]
     */
    private function getCombinedSources(StrategyInterface $strategy, OutputMappingSettings $configuration): array
    {
        $sourcesValidator = $strategy->getSourcesValidator();

        $physicalDataFiles = $strategy->listSources(
            $configuration->getSourcePathPrefix(),
            $strategy->getMapping(),
        );
        $physicalManifests = $strategy->listManifests($configuration->getSourcePathPrefix());

        $sourcesValidator->validatePhysicalFilesWithManifest($physicalDataFiles, $physicalManifests);
        $sourcesValidator->validatePhysicalFilesWithConfiguration(
            $physicalDataFiles,
            $strategy->getMapping(),
        );
        $sourcesValidator->validateManifestWithConfiguration(
            $physicalManifests,
            $strategy->getMapping(),
        );

        $mappingCombiner = $strategy->getMappingCombiner();
        $combinedSources = $mappingCombiner->combineDataItemsWithConfigurations(
            $physicalDataFiles,
            $strategy->getMapping(),
        );

        return $mappingCombiner->combineSourcesWithManifests(
            $combinedSources,
            $physicalManifests,
        );
    }
}
