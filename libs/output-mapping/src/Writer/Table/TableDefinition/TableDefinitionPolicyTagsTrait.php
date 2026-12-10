<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Writer\Table\TableDefinition;

use Keboola\OutputMapping\Exception\InvalidOutputException;

/**
 * Renders the policy tags into the payload of POST /buckets/{id}/tables-definition as
 * `columns[].definition.policyTag`, so that the table is created protected before its first row.
 *
 * A `definition` holding only a policy tag keeps the column untyped. A tag naming a column which is not part of
 * the payload is a user error: Storage would never see it and the column would load unprotected.
 */
trait TableDefinitionPolicyTagsTrait
{
    /** @var array<string, string> */
    private array $policyTags = [];

    /**
     * @param array<string, string> $policyTags policy tag resource name keyed by column name
     */
    public function setPolicyTags(array $policyTags): void
    {
        $this->policyTags = $policyTags;
    }

    /**
     * @param array<mixed> $requestData
     * @return array<mixed>
     */
    private function withPolicyTags(array $requestData): array
    {
        if ($this->policyTags === []) {
            return $requestData;
        }

        $remaining = $this->policyTags;
        $columns = is_array($requestData['columns'] ?? null) ? $requestData['columns'] : [];
        foreach ($columns as $index => $column) {
            if (!is_array($column)) {
                continue;
            }
            $columnName = is_scalar($column['name'] ?? null) ? (string) $column['name'] : '';
            foreach ($remaining as $taggedColumn => $policyTag) {
                if (strcasecmp((string) $taggedColumn, $columnName) !== 0) {
                    continue;
                }
                $definition = is_array($column['definition'] ?? null) ? $column['definition'] : [];
                $definition['policyTag'] = $policyTag;
                $column['definition'] = $definition;
                $columns[$index] = $column;
                unset($remaining[$taggedColumn]);
                break;
            }
        }
        $requestData['columns'] = $columns;

        if ($remaining !== []) {
            throw new InvalidOutputException(sprintf(
                'Table "%s": column(s) "%s" in "policy_tags" are not among the columns of the table.',
                is_scalar($requestData['name'] ?? null) ? (string) $requestData['name'] : '',
                implode('", "', array_keys($remaining)),
            ));
        }

        return $requestData;
    }
}
