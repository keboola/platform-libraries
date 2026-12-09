<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Writer\Table;

interface TableDefinitionWithPolicyTagsInterface
{
    /**
     * BigQuery policy tags, keyed by column name, to be rendered into the payload returned by getRequestData().
     *
     * @param array<string, string> $policyTags
     */
    public function setPolicyTags(array $policyTags): void;
}
