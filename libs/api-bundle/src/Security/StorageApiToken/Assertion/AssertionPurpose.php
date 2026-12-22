<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

/**
 * The closed list of purposes of an exchange, one per entry service. Connection refuses any other value.
 */
enum AssertionPurpose: string
{
    case AiService = 'aiService';
    case BillingApi = 'billingApi';
    case EditorService = 'editorService';
    case JobQueue = 'jobQueue';
    case McpServer = 'mcpServer';
    case Metastore = 'metastore';
    case NotificationService = 'notificationService';
    case OauthService = 'oauthService';
    case QueryService = 'queryService';
    case RunnerSyncApi = 'runnerSyncApi';
    case SandboxesService = 'sandboxesService';
    case SapiImporter = 'sapiImporter';
    case Scheduler = 'scheduler';
    case Stream = 'stream';
    case Vault = 'vault';
}
