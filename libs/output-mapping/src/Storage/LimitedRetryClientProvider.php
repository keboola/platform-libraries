<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Storage;

use Keboola\StorageApi\BranchAwareClient;
use Keboola\StorageApi\Client;
use Keboola\StorageApiBranch\ClientWrapper;

/**
 * Storage client for a request which must not hold a load back for long. The client of a job retries a server
 * error with a delay which doubles every time, so a lasting outage would keep the request waiting for hours.
 *
 * The client is created on first use and reused, so a run which never asks for it makes no extra request.
 */
class LimitedRetryClientProvider
{
    /**
     * Retries after 1, 2, 4, 8 and 16 seconds: long enough to outlive a short restart of Storage. Each attempt has the
     * request timeout of the client on top (120 seconds), which matters only when Storage does not answer at all.
     */
    public const MAX_TRIES = 5;

    private Client|BranchAwareClient|null $client = null;

    public function __construct(private readonly ClientWrapper $clientWrapper)
    {
    }

    public function getClient(): Client|BranchAwareClient
    {
        if ($this->client === null) {
            // a copy of the options: token, branch, run ID and backend configuration stay as they are
            $options = $this->clientWrapper->getClientOptionsReadOnly();
            $options->setBackoffMaxTries(min($options->getBackoffMaxTries() ?? self::MAX_TRIES, self::MAX_TRIES));
            $this->client = (new ClientWrapper($options))->getTableAndFileStorageClient();
        }
        return $this->client;
    }
}
