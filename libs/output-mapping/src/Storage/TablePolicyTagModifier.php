<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Storage;

use GuzzleHttp\Exception\ConnectException;
use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApiBranch\ClientWrapper;
use Psr\Log\LoggerInterface;
use Throwable;

/**
 * Applies the policy tags of the mapping to a table which already exists, before the table is loaded.
 *
 * The mapping is the source of truth: a column without a tag gets the configured one and a column with a
 * different tag gets it replaced. A tag is never removed - a column which is not in the mapping keeps the tag it
 * has.
 *
 * All configured tags are sent on every load: Storage compares them with the current state of the table. It answers
 * with a job whose parameters list only the columns whose tag changes, each with the tag it replaces.
 *
 * The job is waited for even when it changes nothing: it locks the table, and a load which meets the lock starts
 * much later than one which waited.
 */
class TablePolicyTagModifier
{
    private const ERROR_TAG_NOT_VERIFIED = 'storage.policyTags.existenceNotVerified';
    private const ERROR_CURRENT_TAG_CHANGED = 'storage.policyTags.currentTagChanged';
    private const MAX_ATTEMPTS = 2;

    private readonly LimitedRetryClientProvider $updateClientProvider;

    public function __construct(
        private readonly ClientWrapper $clientWrapper,
        private readonly LoggerInterface $logger,
        ?LimitedRetryClientProvider $updateClientProvider = null,
    ) {
        $this->updateClientProvider = $updateClientProvider ?? new LimitedRetryClientProvider($clientWrapper);
    }

    /**
     * @param array<string, string> $policyTags policy tag resource name keyed by column name
     */
    public function updatePolicyTags(TableInfo $tableInfo, array $policyTags): void
    {
        if ($policyTags === []) {
            return;
        }

        $requestedTags = $this->matchTableColumns($tableInfo, $policyTags);
        $recordedTags = array_change_key_case($tableInfo->getColumnPolicyTags(), CASE_LOWER);

        for ($attempt = 1; $attempt <= self::MAX_ATTEMPTS; $attempt++) {
            try {
                $job = $this->requestUpdate($tableInfo->getId(), $requestedTags);
            } catch (ClientException | ConnectException $e) {
                if ($this->canLoadWithoutCheck($e, $requestedTags, $recordedTags)) {
                    $this->logger->warning(sprintf(
                        'The current policy tags of table "%s" could not be checked: %s The load continues with ' .
                        'the policy tags Storage last recorded, which match the configuration.',
                        $tableInfo->getId(),
                        rtrim($e->getMessage(), '.') . '.',
                    ));
                    return;
                }
                if (self::isServerFailure($e)) {
                    // stays a retryable application error
                    throw $e;
                }
                throw $this->createUserError($tableInfo, $e->getMessage(), $e->getCode(), $e);
            }

            $replacedTags = self::readChangedColumns($job);
            $finishedJob = $this->waitForJob($job);
            if (($finishedJob['status'] ?? null) !== 'error') {
                $this->logChanges($tableInfo, $requestedTags, $replacedTags, $recordedTags);
                return;
            }

            $error = is_array($finishedJob['error'] ?? null) ? $finishedJob['error'] : [];
            if (($error['code'] ?? null) === self::ERROR_CURRENT_TAG_CHANGED && $attempt < self::MAX_ATTEMPTS) {
                // somebody changed the tag between the request and the job; a new request starts from the new tag
                $this->logger->info(sprintf(
                    'A policy tag of table "%s" changed during the update, sending the update again.',
                    $tableInfo->getId(),
                ));
                continue;
            }

            $message = $error['message'] ?? null;
            throw $this->createUserError($tableInfo, is_string($message) ? $message : 'The Storage job failed.');
        }
    }

    /**
     * @param array<string, string> $policyTags
     * @return array<string, string> policy tags keyed by the column name as the table spells it
     */
    private function matchTableColumns(TableInfo $tableInfo, array $policyTags): array
    {
        $requestedTags = [];
        $unknownColumns = [];
        foreach ($policyTags as $configuredColumn => $policyTag) {
            $columnName = self::findColumn($tableInfo->getColumns(), (string) $configuredColumn);
            if ($columnName === null) {
                $unknownColumns[] = (string) $configuredColumn;
                continue;
            }
            $requestedTags[$columnName] = $policyTag;
        }

        if ($unknownColumns !== []) {
            // A column the table does not have would be created by the load without the tag. Adding it here is
            // not safe either: a misspelled name would get a tagged empty column while the real one loads
            // unprotected.
            throw new InvalidOutputException(sprintf(
                'Table "%s": column(s) "%s" in "policy_tags" are not in the table. Declare them in "schema" or ' .
                '"columns" to add them with their policy tag.',
                $tableInfo->getId(),
                implode('", "', $unknownColumns),
            ));
        }

        return $requestedTags;
    }

    /**
     * Returns the created job, unlike Client::updateTableDefinition(), which returns only the result of the job: the
     * replaced tags are in the parameters of the job.
     *
     * @param array<string, string> $requestedTags
     * @return array<mixed> the created Storage job
     */
    private function requestUpdate(string $tableId, array $requestedTags): array
    {
        $columns = [];
        foreach ($requestedTags as $columnName => $policyTag) {
            $columns[] = ['name' => (string) $columnName, 'policyTag' => $policyTag];
        }

        $job = $this->updateClientProvider->getClient()->apiPutJson(
            sprintf('tables/%s/definition', $tableId),
            ['columns' => $columns],
            false,
        );
        return is_array($job) ? $job : [];
    }

    /**
     * A failed check does not stop a load whose tags are in place as far as Storage knows: the load makes its own
     * requests and reports an outage itself. The exception is a tag whose existence could not be verified. Storage
     * asks that only for a tag which differs from the current one.
     *
     * @param array<string, string> $requestedTags
     * @param array<string, string> $recordedTags keyed by lower-cased column name
     */
    private function canLoadWithoutCheck(
        ClientException|ConnectException $e,
        array $requestedTags,
        array $recordedTags,
    ): bool {
        if (!self::isServerFailure($e)) {
            return false;
        }
        if ($e instanceof ClientException && $e->getStringCode() === self::ERROR_TAG_NOT_VERIFIED) {
            return false;
        }
        foreach ($requestedTags as $columnName => $policyTag) {
            $recordedTag = $recordedTags[strtolower((string) $columnName)] ?? null;
            if ($recordedTag === null || PolicyTagKey::of($recordedTag) !== PolicyTagKey::of($policyTag)) {
                return false;
            }
        }
        return true;
    }

    /**
     * A 5xx, or no answer at all. The Storage client passes on the exception of Guzzle when it gets no connection
     * or the request times out. When the connection breaks later, it throws its own exception without an HTTP status.
     * The request does not wait for its job, so a failed job, which has no status either, cannot get here.
     */
    private static function isServerFailure(ClientException|ConnectException $e): bool
    {
        return $e instanceof ConnectException || $e->getCode() >= 500 || $e->getCode() === 0;
    }

    /**
     * Columns whose tag the job changes, with the tag each of them has now (null for none).
     *
     * @param array<mixed> $job
     * @return array<string, string|null>|null null when the job does not say
     */
    private static function readChangedColumns(array $job): ?array
    {
        $operationParams = $job['operationParams'] ?? null;
        $columns = is_array($operationParams) ? ($operationParams['columns'] ?? null) : null;
        if (!is_array($columns)) {
            return null;
        }

        $changedColumns = [];
        foreach ($columns as $column) {
            if (!is_array($column) || !is_string($column['name'] ?? null)) {
                return null;
            }
            if (($column['policyTagSet'] ?? false) !== true) {
                continue;
            }
            // a column without a tag may come without the key
            $previousTag = $column['policyTagPrevious'] ?? null;
            if ($previousTag !== null && !is_string($previousTag)) {
                return null;
            }
            $changedColumns[$column['name']] = $previousTag;
        }
        return $changedColumns;
    }

    /**
     * Waits with the client of the job, as every other Storage job of the output mapping.
     *
     * @param array<mixed> $job
     * @return array<mixed>
     */
    private function waitForJob(array $job): array
    {
        $jobId = $job['id'] ?? null;
        if (!is_int($jobId) && !(is_string($jobId) && ctype_digit($jobId))) {
            throw new ClientException('Storage did not return a job for the update of policy tags.');
        }
        $finishedJob = $this->clientWrapper->getTableAndFileStorageClient()->waitForJob($jobId);
        if (!is_array($finishedJob)) {
            throw new ClientException(sprintf('Storage job "%s" was not found.', $jobId));
        }
        return $finishedJob;
    }

    /**
     * @param array<string, string> $requestedTags
     * @param array<string, string|null>|null $replacedTags null when Storage did not say what changed
     * @param array<string, string> $recordedTags keyed by lower-cased column name
     */
    private function logChanges(
        TableInfo $tableInfo,
        array $requestedTags,
        ?array $replacedTags,
        array $recordedTags,
    ): void {
        if ($replacedTags === null) {
            // fall back to the table detail
            $replacedTags = [];
            foreach ($requestedTags as $columnName => $policyTag) {
                $recordedTag = $recordedTags[strtolower((string) $columnName)] ?? null;
                if ($recordedTag !== null && PolicyTagKey::of($recordedTag) === PolicyTagKey::of($policyTag)) {
                    continue;
                }
                $replacedTags[$columnName] = $recordedTag;
            }
        }

        if ($replacedTags === []) {
            return;
        }

        $this->logger->info(sprintf(
            'Policy tags of column(s) "%s" of table "%s" were set.',
            implode('", "', array_keys($replacedTags)),
            $tableInfo->getId(),
        ));

        $newTags = array_change_key_case($requestedTags, CASE_LOWER);
        foreach ($replacedTags as $columnName => $previousTag) {
            $newTag = $newTags[strtolower((string) $columnName)] ?? null;
            if ($previousTag === null
                || $newTag === null
                || PolicyTagKey::of($previousTag) === PolicyTagKey::of($newTag)
            ) {
                continue;
            }
            // Replacing a tag can lower the protection someone set through Storage or BigQuery, so it is visible in
            // the job events, not only in Storage's own event.
            $this->logger->warning(sprintf(
                'Replaced the policy tag of column "%s" of table "%s": "%s" is now "%s".',
                $columnName,
                $tableInfo->getId(),
                $previousTag,
                $newTag,
            ));
        }
    }

    private function createUserError(
        TableInfo $tableInfo,
        string $message,
        int $code = 0,
        ?Throwable $previous = null,
    ): InvalidOutputException {
        return new InvalidOutputException(
            sprintf('Cannot set policy tags of table "%s": %s', $tableInfo->getId(), $message),
            $code,
            $previous,
        );
    }

    /**
     * @param array<int|string> $tableColumns
     */
    private static function findColumn(array $tableColumns, string $columnName): ?string
    {
        foreach ($tableColumns as $tableColumn) {
            if (strcasecmp((string) $tableColumn, $columnName) === 0) {
                return (string) $tableColumn;
            }
        }
        return null;
    }
}
