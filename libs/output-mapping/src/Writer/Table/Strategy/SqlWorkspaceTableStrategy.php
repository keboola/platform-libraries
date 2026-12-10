<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Writer\Table\Strategy;

use InvalidArgumentException;
use Keboola\OutputMapping\Configuration\Table\Manifest\Adapter as TableAdapter;
use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\Exception\OutputOperationException;
use Keboola\OutputMapping\Mapping\MappingFromProcessedConfiguration;
use Keboola\OutputMapping\Mapping\MappingFromRawConfiguration;
use Keboola\OutputMapping\MappingCombiner\MappingCombinerInterface;
use Keboola\OutputMapping\MappingCombiner\WorkspaceMappingCombiner;
use Keboola\OutputMapping\SourcesValidator\SourcesValidatorInterface;
use Keboola\OutputMapping\SourcesValidator\WorkspaceSourcesValidator;
use Keboola\OutputMapping\Writer\FileItem;
use Keboola\OutputMapping\Writer\Helper\Path;
use Keboola\OutputMapping\Writer\Table\Source\SourceType;
use Keboola\OutputMapping\Writer\Table\Source\WorkspaceItemSource;
use Keboola\OutputMapping\Writer\Table\StrategyInterface;
use Keboola\StagingProvider\Staging\File\FileFormat;
use Keboola\StagingProvider\Staging\File\FileStagingInterface;
use Keboola\StagingProvider\Staging\StagingInterface;
use Keboola\StagingProvider\Staging\Workspace\WorkspaceStagingInterface;
use Keboola\StorageApiBranch\ClientWrapper;
use Psr\Log\LoggerInterface;
use RuntimeException;
use Symfony\Component\Filesystem\Filesystem;
use Symfony\Component\Finder\Finder;
use Symfony\Component\Finder\SplFileInfo;
use Throwable;

class SqlWorkspaceTableStrategy implements StrategyInterface
{
    public const DIRECT_GRANT_UNLOAD_STRATEGY = 'direct-grant';

    private readonly WorkspaceStagingInterface $dataStorage;

    private const LAYOUT_KEYS = ['time_partitioning', 'range_partitioning', 'clustering'];

    private bool $hasDirectGrantUnloadStrategy = false;

    /** @var array<string, string[]> */
    private array $directGrantSourcesWithLayout = [];

    /** @var list<string> sources of direct-grant tables whose mapping sets policy tags */
    private array $directGrantSourcesWithPolicyTags = [];

    /** @var MappingFromRawConfiguration[] */
    private array $mapping = [];

    // @phpstan-ignore-next-line unused parameters are required by the interface
    public function __construct(
        ClientWrapper $clientWrapper,
        LoggerInterface $logger,
        StagingInterface $dataStorage,
        private readonly FileStagingInterface $metadataStorage,
        private readonly FileFormat $format,
        bool $isFailedJob = false,
        array $rawConfiguration = [],
    ) {
        if (!$dataStorage instanceof WorkspaceStagingInterface) {
            throw new InvalidArgumentException('Data storage must be instance of WorkspaceStagingInterface');
        }

        $this->dataStorage = $dataStorage;
        foreach ($rawConfiguration['mapping'] ?? [] as $mappingItem) {
            // Skip configurations with direct-grant unload strategy
            // These will be handled separately and don't need processing OM
            if (($mappingItem['unload_strategy'] ?? '') === SqlWorkspaceTableStrategy::DIRECT_GRANT_UNLOAD_STRATEGY) {
                $this->hasDirectGrantUnloadStrategy = true;
                $layoutKeys = array_values(array_filter(
                    self::LAYOUT_KEYS,
                    static fn(string $key): bool => isset($mappingItem[$key]),
                ));
                if ($layoutKeys) {
                    $this->directGrantSourcesWithLayout[(string) ($mappingItem['source'] ?? '')] = $layoutKeys;
                }
                if (!empty($mappingItem['policy_tags'])) {
                    $this->directGrantSourcesWithPolicyTags[] = (string) ($mappingItem['source'] ?? '');
                }
                continue;
            }
            $this->mapping[] = new MappingFromRawConfiguration($mappingItem);
        }
    }

    public function getMapping(): array
    {
        return $this->mapping;
    }

    public function getDataStorage(): WorkspaceStagingInterface
    {
        return $this->dataStorage;
    }

    public function getMetadataStorage(): FileStagingInterface
    {
        return $this->metadataStorage;
    }

    /**
     * @return array {
     *      dataWorkspaceId: string,
     *      dataObject: string
     * }
     */
    public function prepareLoadTaskOptions(MappingFromProcessedConfiguration $source): array
    {
        if ($source->getItemSourceType() !== SourceType::WORKSPACE) {
            throw new InvalidArgumentException(sprintf(
                'Argument $source is expected to be type of "%s", "%s" given',
                SourceType::WORKSPACE->value,
                $source->getItemSourceType()->value,
            ));
        }

        return [
            'dataWorkspaceId' => $source->getWorkspaceId(),
            'dataObject' => $source->getDataObject(),
        ];
    }

    public function readFileManifest(FileItem $manifest): array
    {
        $manifestFile = sprintf(
            '%s/%s/%s',
            $this->metadataStorage->getPath(),
            $manifest->getPath(),
            $manifest->getName(),
        );
        $adapter = new TableAdapter($this->format);
        $fs = new Filesystem();
        if (!$fs->exists($manifestFile)) {
            throw new InvalidOutputException("File '$manifestFile' not found.");
        }
        try {
            $fileHandler = new SplFileInfo($manifestFile, '', basename($manifestFile));
            $serialized = $fileHandler->getContents();
            return $adapter->deserialize($serialized);
        } catch (Throwable $e) {
            throw new InvalidOutputException(
                sprintf(
                    'Failed to parse manifest file "%s" as "%s": %s',
                    $manifestFile,
                    $this->format->value,
                    $e->getMessage(),
                ),
                $e->getCode(),
                $e,
            );
        }
    }

    /**
     * @param MappingFromRawConfiguration[] $configurations
     */
    public function listSources(string $dir, array $configurations): array
    {
        $sources = [];
        foreach ($configurations as $mapping) {
            $source = $mapping->getSourceName();
            $sources[$source] = new WorkspaceItemSource($source, $this->dataStorage->getWorkspaceId(), $source, false);
        }
        return $sources;
    }

    public function listManifests(string $dir): array
    {
        try {
            $dir = Path::join($this->metadataStorage->getPath(), $dir);
            $foundFiles = (new Finder())->files()->name('*.manifest')->in($dir)->depth(0);
        } catch (InvalidArgumentException $e) {
            throw new OutputOperationException(sprintf('Failed to list files: "%s".', $e->getMessage()), $e);
        }
        $files = [];
        $fs = new Filesystem();
        foreach ($foundFiles as $file) {
            $path = $fs->makePathRelative($file->getPath(), $this->metadataStorage->getPath());
            $pathName = $path . $file->getFilename();
            $files[$pathName] = new FileItem($pathName, $path, $file->getBasename(), false);
        }
        return $files;
    }

    public function hasSlicer(): bool
    {
        return false;
    }

    public function sliceFiles(array $combinedMapping, string $dataType): void
    {
        throw new RuntimeException('Not implemented');
    }

    public function getSourcesValidator(): SourcesValidatorInterface
    {
        return new WorkspaceSourcesValidator();
    }

    public function getMappingCombiner(): MappingCombinerInterface
    {
        return new WorkspaceMappingCombiner($this->dataStorage->getWorkspaceId());
    }

    public function hasDirectGrantUnloadStrategy(): bool
    {
        return $this->hasDirectGrantUnloadStrategy;
    }

    /**
     * @return array<string, string[]>
     */
    public function getDirectGrantSourcesWithLayout(): array
    {
        return $this->directGrantSourcesWithLayout;
    }

    /**
     * @return list<string>
     */
    public function getDirectGrantSourcesWithPolicyTags(): array
    {
        return $this->directGrantSourcesWithPolicyTags;
    }
}
