<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Redaction;

use Generator;
use Keboola\OpenTelemetryBundle\Redaction\SqlRedactor;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class SqlRedactorTest extends TestCase
{
    public static function sqlProvider(): Generator
    {
        yield 'account statement' => [
            'mysql',
            "ALTER USER 'bob'@'%' IDENTIFIED BY 'SECRET-CANARY-password'",
            'ALTER USER ?@? IDENTIFIED BY ?',
        ];
        yield 'doubled quotes' => ['mysql', "SELECT 'a''SECRET-CANARY' FROM t", 'SELECT ? FROM t'];
        yield 'mysql backslash escape' => ['mysql', "SELECT 'a\\'SECRET-CANARY' FROM t", 'SELECT ? FROM t'];
        yield 'mysql double quoted string' => [
            'mysql',
            'SELECT * FROM t WHERE a = "SECRET-CANARY"',
            'SELECT * FROM t WHERE a = ?',
        ];
        yield 'mariadb double quoted string' => ['mariadb', 'SELECT "SECRET-CANARY"', 'SELECT ?'];
        yield 'mysql apostrophe in double quotes' => [
            'mysql',
            'SELECT "it\'s", \'SECRET-CANARY-1\', "O\'Brien" FROM t WHERE p = \'SECRET-CANARY-2\'',
            'SELECT ?, ?, ? FROM t WHERE p = ?',
        ];
        yield 'mysql apostrophe in backticks' => [
            'mysql',
            "SELECT `o'k` FROM t WHERE p = 'SECRET-CANARY'",
            "SELECT `o'k` FROM t WHERE p = ?",
        ];
        yield 'postgres quoted identifiers' => [
            'postgresql',
            'SELECT "UserName", "it\'s" FROM "Users" WHERE p = \'SECRET-CANARY\'',
            'SELECT "UserName", "it\'s" FROM "Users" WHERE p = ?',
        ];
        yield 'postgres backslash is not an escape' => [
            'postgresql',
            "SELECT * FROM t WHERE path = 'C:\\' AND p = 'SECRET-CANARY'",
            'SELECT * FROM t WHERE path = ? AND p = ?',
        ];
        yield 'postgres escape string' => ['postgresql', "SELECT E'a\\'SECRET-CANARY', 'b'", 'SELECT ?, ?'];
        yield 'standard system with a backslash' => [
            'microsoft.sql_server',
            "SELECT 'C:\\', 'SECRET-CANARY'",
            'SELECT ?, ?',
        ];
        yield 'unknown system with a backslash' => [
            'other_sql',
            "SELECT * FROM t WHERE path = 'C:\\' AND p = 'SECRET-CANARY'",
            '[redacted]',
        ];
        yield 'no system with a backslash' => [null, "SELECT 'a\\'SECRET-CANARY'", '[redacted]'];
        yield 'no system' => [null, "SELECT 'SECRET-CANARY' FROM t", 'SELECT ? FROM t'];
        yield 'no system, double quotes' => [null, 'SELECT "SECRET-CANARY" FROM t', 'SELECT ? FROM t'];
        yield 'unknown system, double quotes' => ['other_sql', 'SELECT "SECRET-CANARY"', 'SELECT ?'];
        yield 'no system, hash comment' => [
            null,
            "SELECT a # it's SECRET-CANARY\nFROM t WHERE p = 'SECRET-CANARY'",
            "SELECT a #?\nFROM t WHERE p = ?",
        ];
        yield 'no system, dollar quotes' => [null, "SELECT $$ it's SECRET-CANARY $$, 'b'", 'SELECT ?, ?'];
        yield 'prefixed strings' => [
            'mysql',
            "SELECT X'DEADBEEF', N'SECRET-CANARY', _utf8mb4'SECRET-CANARY', b'101'",
            'SELECT ?, ?, ?, ?',
        ];
        yield 'hex and binary' => ['mysql', 'SELECT 0xDEADBEEF, 0b1010', 'SELECT ?, ?'];
        yield 'numbers' => [
            'mysql',
            'SELECT 42, 3.14, 1e10, .5 FROM t WHERE a = -5 AND b=a-1 LIMIT 10',
            'SELECT ?, ?, ?, ? FROM t WHERE a = -? AND b=a-? LIMIT ?',
        ];
        yield 'booleans' => ['postgresql', 'UPDATE t SET a = TRUE, b = false', 'UPDATE t SET a = ?, b = ?'];
        yield 'identifiers with booleans in them' => [
            'mysql',
            'SELECT is_true, untrue, falsehood, true1, t.TRUE, $false FROM truefalse',
            'SELECT is_true, untrue, falsehood, true1, t.?, $? FROM truefalse',
        ];
        yield 'identifiers with digits' => [
            'mysql',
            'SELECT t0.id AS id_1, o0_.name, 2fa_code FROM users t0 WHERE t0.id = ?',
            'SELECT t0.id AS id_1, o0_.name, 2fa_code FROM users t0 WHERE t0.id = ?',
        ];
        yield 'savepoint' => ['mysql', 'SAVEPOINT DOCTRINE_2', 'SAVEPOINT DOCTRINE_2'];
        yield 'postgres dollar quotes' => [
            'postgresql',
            "SELECT $$ it's SECRET-CANARY $$, \$tag\$ SECRET-CANARY $$ \$tag\$ FROM t WHERE a = \$1",
            'SELECT ?, ? FROM t WHERE a = $1',
        ];
        yield 'list of literals' => [
            'mysql',
            'SELECT * FROM t WHERE id IN (1, 2, 3)',
            'SELECT * FROM t WHERE id IN (?)',
        ];
        yield 'list of placeholders' => [
            'mysql',
            'DELETE FROM t WHERE id in (?, ?,?)',
            'DELETE FROM t WHERE id in (?)',
        ];
        yield 'values are not collapsed' => [
            'mysql',
            'INSERT INTO t (a, b) VALUES (?, ?)',
            'INSERT INTO t (a, b) VALUES (?, ?)',
        ];
        yield 'line comment' => [
            'mysql',
            "SELECT a -- it's SECRET-CANARY\nFROM t WHERE p = 'SECRET-CANARY'",
            "SELECT a --?\nFROM t WHERE p = ?",
        ];
        yield 'block comment' => [
            'postgresql',
            "SELECT /* it's SECRET-CANARY */ a FROM t WHERE p = 'SECRET-CANARY'",
            'SELECT /*?*/ a FROM t WHERE p = ?',
        ];
        yield 'mysql hash comment' => [
            'mysql',
            "SELECT a # it's SECRET-CANARY\nFROM t WHERE p = 'SECRET-CANARY'",
            "SELECT a #?\nFROM t WHERE p = ?",
        ];
        yield 'sqlite quoted identifier' => ['sqlite', 'SELECT "name" FROM t', 'SELECT "name" FROM t'];
        yield 'current name of SQL Server' => [
            'microsoft.sql_server',
            'SELECT "name" FROM t',
            'SELECT "name" FROM t',
        ];
        yield 'current name of Oracle' => ['oracle.db', 'SELECT "name" FROM t', 'SELECT "name" FROM t'];
        yield 'current name of Db2' => ['ibm.db2', 'SELECT "name" FROM t', 'SELECT "name" FROM t'];
        yield 'postgres hash operator' => ['postgresql', "SELECT data #> '{a}' FROM t", 'SELECT data #> ? FROM t'];
        yield 'truncated string' => [
            'mysql',
            "SELECT * FROM t WHERE p = 'SECRET-CANARY trunc",
            'SELECT * FROM t WHERE p = ?',
        ];
        yield 'truncated after a backslash' => ['mysql', "SELECT 'SECRET-CANARY\\", 'SELECT ?'];
        yield 'truncated double quoted string' => ['mysql', 'SELECT "SECRET-CANARY', 'SELECT ?'];
        yield 'truncated identifier' => ['postgresql', 'SELECT "SECRET-CANARY', 'SELECT ?'];
        yield 'truncated backtick identifier' => ['mysql', 'SELECT `SECRET-CANARY', 'SELECT ?'];
        yield 'truncated dollar quote' => ['postgresql', 'SELECT $$ SECRET-CANARY', 'SELECT ?'];
        yield 'truncated comment' => ['mysql', 'SELECT a /* SECRET-CANARY', 'SELECT a /*?*/'];
        yield 'token in an identifier' => ['mysql', 'SELECT `kbc_at_SECRET-CANARY`', 'SELECT `[redacted]`'];
    }

    #[DataProvider('sqlProvider')]
    public function testRedactsLiterals(?string $system, string $sql, string $expected): void
    {
        self::assertSame($expected, SqlRedactor::redact($sql, $system));
    }

    public function testRedactsAStatementOfTheMaximumLengthWhole(): void
    {
        $sql = 'SELECT ' . str_repeat('a', 32768 - strlen('SELECT  = 1')) . ' = 1';

        self::assertSame(substr($sql, 0, -1) . '?', SqlRedactor::redact($sql, 'mysql'));
    }

    public function testCutsALongerStatement(): void
    {
        $sql = "SELECT '" . str_repeat('a', 40000) . "SECRET-CANARY' FROM t WHERE p = 'SECRET-CANARY'";

        self::assertSame('SELECT ? [cut]', SqlRedactor::redact($sql, 'mysql'));
    }

    public function testCutsBetweenCharacters(): void
    {
        // two bytes each, and the limit falls inside one of them
        $redacted = SqlRedactor::redact('SELECT ' . str_repeat('é', 20000), 'mysql');

        self::assertSame('SELECT ' . str_repeat('é', 16380) . ' [cut]', $redacted);
    }

    public static function cutProvider(): Generator
    {
        yield 'mysql' => [
            'mysql',
            "SELECT 'a''SECRET', \"it's SECRET\", 'b\\'SECRET', X'SECRET', _utf8mb4'SECRET' /* it's SECRET */, "
                . "-- 'SECRET\n # SECRET\n 'SECRET'",
        ];
        yield 'postgresql' => [
            'postgresql',
            "SELECT 'a''SECRET', E'b\\'SECRET', U&'SECRET', \$tag\$ SECRET \$tag\$, \$\$ SECRET \$\$, "
                . "\"it's\", /* SECRET */ 'SECRET'",
        ];
        yield 'unknown' => [null, "SELECT 'a''SECRET', \"SECRET\", \$\$ SECRET \$\$, # SECRET\n 'SECRET'"];
    }

    /**
     * A statement can be cut anywhere, by the limit or by the SDK.
     */
    #[DataProvider('cutProvider')]
    public function testACutStatementKeepsNoLiteral(?string $system, string $sql): void
    {
        for ($length = 0; $length <= strlen($sql); $length++) {
            self::assertStringNotContainsString(
                'SEC',
                SqlRedactor::redact(substr($sql, 0, $length), $system),
                substr($sql, 0, $length),
            );
        }
    }
}
