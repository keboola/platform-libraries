<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\Storage;

use Generator;
use Keboola\OutputMapping\Storage\AbstractTableStructureModifier;
use PHPUnit\Framework\TestCase;

class TableStructureModifierPolicyTagTest extends TestCase
{
    private const TAG = 'projects/test-project/locations/eu/taxonomies/1/policyTags/11';

    public function provideDefinitions(): Generator
    {
        yield 'untyped table, no definition' => [null, false, self::TAG, ['policyTag' => self::TAG]];
        yield 'untyped table, description only' => [
            ['description' => 'desc'],
            false,
            self::TAG,
            ['description' => 'desc', 'policyTag' => self::TAG],
        ];
        yield 'typed table, typed definition' => [
            ['type' => 'STRING', 'nullable' => true],
            true,
            self::TAG,
            ['type' => 'STRING', 'nullable' => true, 'policyTag' => self::TAG],
        ];
        // a column added by its base type alone cannot carry the tag; TablePolicyTagModifier sets it before the load
        yield 'typed table, base type only' => [null, true, self::TAG, null];
        yield 'no tag' => [['type' => 'STRING'], true, null, ['type' => 'STRING']];
    }

    /**
     * @dataProvider provideDefinitions
     */
    public function testWithPolicyTag(
        ?array $definition,
        bool $tableIsTyped,
        ?string $policyTag,
        ?array $expected,
    ): void {
        self::assertSame($expected, ModifierProbe::probeWithPolicyTag($definition, $tableIsTyped, $policyTag));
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
    public static function probeWithPolicyTag(?array $definition, bool $tableIsTyped, ?string $policyTag): ?array
    {
        return self::withPolicyTag($definition, $tableIsTyped, $policyTag);
    }

    /**
     * @param array<string, string> $policyTags
     */
    public static function probeFindPolicyTag(array $policyTags, string $columnName): ?string
    {
        return self::findPolicyTag($policyTags, $columnName);
    }
}
