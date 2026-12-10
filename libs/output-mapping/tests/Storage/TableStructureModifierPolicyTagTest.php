<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\Storage;

use Generator;
use Keboola\OutputMapping\Storage\AbstractTableStructureModifier;
use PHPUnit\Framework\TestCase;

class TableStructureModifierPolicyTagTest extends TestCase
{
    private const TAG = 'projects/test-project/locations/eu/taxonomies/1/policyTags/11';

    public function provideRequests(): Generator
    {
        yield 'untyped table, no definition' => [
            [null, null, false, 'bigquery', self::TAG],
            [['policyTag' => self::TAG], null],
        ];
        yield 'untyped table, description only' => [
            [['description' => 'desc'], null, false, 'bigquery', self::TAG],
            [['description' => 'desc', 'policyTag' => self::TAG], null],
        ];
        yield 'typed table, typed definition' => [
            [['type' => 'STRING', 'nullable' => true], null, true, 'bigquery', self::TAG],
            [['type' => 'STRING', 'nullable' => true, 'policyTag' => self::TAG], null],
        ];
        // the definition Storage derives from a base type on BigQuery: native type, nullable, no length or default
        yield 'typed BigQuery table, base type only' => [
            [null, 'STRING', true, 'bigquery', self::TAG],
            [['type' => 'STRING', 'nullable' => true, 'policyTag' => self::TAG], null],
        ];
        yield 'typed BigQuery table, integer base type' => [
            [null, 'INTEGER', true, 'bigquery', self::TAG],
            [['type' => 'INT64', 'nullable' => true, 'policyTag' => self::TAG], null],
        ];
        // Storage refuses a tag on another backend; the request stays as it was
        yield 'typed Snowflake table, base type only' => [
            [null, 'STRING', true, 'snowflake', self::TAG],
            [null, 'STRING'],
        ];
        yield 'no tag' => [
            [null, 'STRING', true, 'bigquery', null],
            [null, 'STRING'],
        ];
    }

    /**
     * @dataProvider provideRequests
     * @param array{?array, ?string, bool, string, ?string} $arguments
     * @param array{?array, ?string} $expected
     */
    public function testWithPolicyTag(array $arguments, array $expected): void
    {
        self::assertSame($expected, ModifierProbe::probeWithPolicyTag(...$arguments));
    }

    public function testFindPolicyTagIsCaseInsensitive(): void
    {
        self::assertSame(self::TAG, ModifierProbe::probeFindPolicyTag(['Email' => self::TAG], 'email'));
        self::assertNull(ModifierProbe::probeFindPolicyTag(['email' => self::TAG], 'phone'));
    }
}

// phpcs:ignore PSR1.Classes.ClassDeclaration.MultipleClasses
abstract class ModifierProbe extends AbstractTableStructureModifier
{
    /**
     * @return array{0: ?array, 1: ?string}
     */
    public static function probeWithPolicyTag(
        ?array $definition,
        ?string $basetype,
        bool $tableIsTyped,
        string $backend,
        ?string $policyTag,
    ): array {
        return self::withPolicyTag($definition, $basetype, $tableIsTyped, $backend, $policyTag);
    }

    /**
     * @param array<string, string> $policyTags
     */
    public static function probeFindPolicyTag(array $policyTags, string $columnName): ?string
    {
        return self::findPolicyTag($policyTags, $columnName);
    }
}
