<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Storage;

use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\Writer\Table\TableDefinitionInterface;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApiBranch\ClientWrapper;

class TableCreator
{
    public function __construct(private readonly ClientWrapper $clientWrapper)
    {
    }

    public function createTableDefinition(string $bucketId, TableDefinitionInterface $tableDefinition): string
    {
        try {
            return $this->clientWrapper->getTableAndFileStorageClient()->createTableDefinition(
                $bucketId,
                $tableDefinition->getRequestData(),
            );
        } catch (ClientException $e) {
            if ($e->getCode() >= 500) {
                // A Storage server error, such as a Data Catalog that did not answer (502), stays a retryable
                // application error. A failed create job comes without an HTTP status (code 0) and is a user
                // error, as in AbstractLoadTableTask::start().
                throw $e;
            }
            throw new InvalidOutputException(
                sprintf(
                    'Cannot create table "%s" definition in Storage API: %s %s',
                    $tableDefinition->getTableName(),
                    $e->getMessage(),
                    json_encode((array) $e->getContextParams()),
                ),
                $e->getCode(),
                $e,
            );
        }
    }
}
