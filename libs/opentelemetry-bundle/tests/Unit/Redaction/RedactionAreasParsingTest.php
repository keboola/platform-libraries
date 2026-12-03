<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Redaction;

use Generator;
use Keboola\OpenTelemetryBundle\Redaction\RedactionAreas;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class RedactionAreasParsingTest extends TestCase
{
    private const ALL = ['url', 'error', 'header', 'sql', 'token', 'process'];

    public static function knownValueProvider(): Generator
    {
        yield 'unset' => [null, self::ALL];
        foreach (['on', 'ON', ' On ', "on\n", 'true', '1', 'yes'] as $value) {
            yield 'value ' . json_encode($value) => [$value, self::ALL];
        }
        foreach (['off', 'OFF', ' Off ', 'false', '0', 'no'] as $value) {
            yield 'value ' . json_encode($value) => [$value, []];
        }
        yield 'one area' => ['sql', ['sql']];
        yield 'one area in upper case' => ['SQL', ['sql']];
        yield 'two areas with spaces' => [' sql , url ', ['url', 'sql']];
        yield 'empty items' => ['sql,,url,', ['url', 'sql']];
        yield 'an area twice' => ['sql,sql', ['sql']];
        yield 'every area' => ['process,token,sql,header,error,url', self::ALL];
    }

    /**
     * @param list<string> $expected
     */
    #[DataProvider('knownValueProvider')]
    public function testReadsAKnownValue(?string $value, array $expected): void
    {
        $areas = RedactionAreas::fromSetting($value);

        self::assertSame($expected, $areas->names());
        self::assertFalse($areas->unknown);
        foreach (self::ALL as $area) {
            self::assertSame(in_array($area, $expected, true), $areas->has($area));
        }
        self::assertSame($expected === self::ALL, $areas->isAll());
        self::assertSame($expected === [], $areas->isNone());
    }

    public static function unknownValueProvider(): Generator
    {
        yield 'a word' => ['maybe'];
        yield 'a typo of an area' => ['sqll'];
        yield 'a typo in a list' => ['sql,urll'];
        yield 'on in a list' => ['on,sql'];
        yield 'off in a list' => ['sql,off'];
        yield 'a synonym of on in a list' => ['true,sql'];
        yield 'a synonym of off in a list' => ['sql,0'];
        yield 'only commas' => [','];
        yield 'only commas and spaces' => [' , '];
        yield 'another separator' => ['sql;url'];
        yield 'spaces between areas' => ['sql url'];
        yield 'empty, as php.ini makes an unquoted off' => [''];
    }

    #[DataProvider('unknownValueProvider')]
    public function testAnUnknownValueMasksEveryArea(string $value): void
    {
        $areas = RedactionAreas::fromSetting($value);

        self::assertTrue($areas->unknown);
        self::assertSame(self::ALL, $areas->names());
        self::assertTrue($areas->isAll());
    }
}
