<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Writer\Table;

use Keboola\OutputMapping\Configuration\Table\Configuration as TableConfiguration;
use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\Mapping\MappingFromRawConfigurationAndPhysicalDataWithManifest;
use Keboola\OutputMapping\OutputMappingSettings;
use Keboola\OutputMapping\SystemMetadata;
use Keboola\OutputMapping\Writer\Helper\ConfigurationMerger;
use Keboola\OutputMapping\Writer\Helper\DeleteWhereHelper;
use Keboola\OutputMapping\Writer\Helper\PrimaryKeyHelper;
use Keboola\OutputMapping\Writer\Helper\TagsHelper;
use Keboola\OutputMapping\Writer\Table\Source\SourceType;
use Psr\Log\LoggerInterface;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;

class TableConfigurationResolver
{
    public function __construct(private readonly LoggerInterface $logger)
    {
    }

    public function resolveTableConfiguration(
        OutputMappingSettings $configuration,
        MappingFromRawConfigurationAndPhysicalDataWithManifest $source,
        array $mappingFromManifest,
        array $mappingFromConfiguration,
        SystemMetadata $systemMetadata,
    ): array {
        if (array_key_exists('policy_tags', $mappingFromManifest)) {
            // Policy tags protect data, so they are only taken from the output mapping configuration, which a
            // person writes and can review. A component cannot set them through its manifest.
            throw new InvalidOutputException(sprintf(
                'The manifest of table "%s" contains "policy_tags". Policy tags can only be set in the output ' .
                'mapping configuration.',
                $source->getSourceName(),
            ));
        }

        $config = ConfigurationMerger::mergeConfigurations($mappingFromManifest, $mappingFromConfiguration);

        $config['destination'] = $this->ensureConfigurationDestination(
            $configuration->getDefaultBucket(),
            $source->getSourceName(),
            $mappingFromManifest['destination'] ?? null,
            $mappingFromConfiguration['destination'] ?? null,
        );

        if (isset($config['primary_key'])) {
            $config['primary_key'] = PrimaryKeyHelper::normalizeKeyArray($this->logger, $config['primary_key']);
        }
        if (isset($config['distribution_key'])) {
            $config['distribution_key'] = PrimaryKeyHelper::normalizeKeyArray(
                $this->logger,
                $config['distribution_key'],
            );
        }

        if (isset($config['delete_where'])) {
            if ($source->getSourceType() === SourceType::WORKSPACE) {
                $config['delete_where'] = array_map(
                    function (array $deleteWhere) use ($source): array {
                        return DeleteWhereHelper::addWorkspaceIdToValuesFromWorkspaceIfMissing(
                            $deleteWhere,
                            $source->getWorkspaceId(),
                        );
                    },
                    $config['delete_where'],
                );
            } elseif (DeleteWhereHelper::hasValuesFromWorkspaceWithoutWorkspaceId($config['delete_where'])) {
                // Only a workspace source can supply the workspace ID; a local source (e.g. DuckDB) has none.
                throw new InvalidOutputException(sprintf(
                    'Cannot delete rows from the output table "%s": the "values_from_workspace" delete filter ' .
                    '("From transformation table") is not supported for this component, because it does not ' .
                    'write its output to a workspace. Use a delete filter with fixed values instead.',
                    $source->getSourceName(),
                ));
            }
        }

        if ($configuration->hasTagStagingFilesFeature()) {
            $config = TagsHelper::addSystemTags($config, $systemMetadata);
        }

        try {
            return (new TableConfiguration())->parse([$config]);
        } catch (InvalidConfigurationException $e) {
            throw new InvalidOutputException(
                sprintf(
                    'Failed to prepare mapping configuration for table %s: %s',
                    $source->getSourceName(),
                    $e->getMessage(),
                ),
                0,
                $e,
            );
        }
    }

    private function ensureConfigurationDestination(
        ?string $defaultBucket,
        string $sourceName,
        ?string $destinationFromManifest = null,
        ?string $destinationFromMapping = null,
    ): string {

        if ($destinationFromMapping) {
            if (!MappingDestination::isTableId($destinationFromMapping)) {
                throw new InvalidOutputException(sprintf(
                    'Failed to resolve destination for output table "%s".',
                    $sourceName,
                ));
            }
            return $destinationFromMapping;
        }

        return $this->resolveDestinationName(
            $destinationFromManifest,
            $sourceName,
            $defaultBucket,
        );
    }

    private function resolveDestinationName(
        ?string $destination,
        string $sourceName,
        ?string $defaultBucket,
    ): string {
        $originalDestination = $destination;
        if ($destination === null || $destination === '') {
            $destination = basename($sourceName, '.csv');
        }

        if (MappingDestination::isTableId($destination)) {
            if ($originalDestination === null || $originalDestination === '') {
                $this->logger->warning(sprintf(
                    'Source table "%s" has neither manifest file nor mapping set, ' .
                    'falling back to the source name as a destination.' .
                    'This behaviour was DEPRECATED and will be removed in the future.',
                    $sourceName,
                ));
            }
            return (string) $destination;
        }

        if ($defaultBucket !== null) {
            return $defaultBucket . '.' . $destination;
        }

        throw new InvalidOutputException(sprintf(
            'Failed to resolve destination for output table "%s".',
            $sourceName,
        ));
    }
}
