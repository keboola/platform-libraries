<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Redaction;

use Generator;
use Keboola\OpenTelemetryBundle\Redaction\DatabaseErrorRedactor;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class DatabaseErrorRedactorTest extends TestCase
{
    private const SYNTAX = 'SQLSTATE[42000]: Syntax error or access violation: 1064 You have an error in your SQL '
        . 'syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near ';
    private const DUPLICATE = 'SQLSTATE[23000]: Integrity constraint violation: 1062 Duplicate entry ';

    public static function echoProvider(): Generator
    {
        yield 'syntax error' => [
            self::SYNTAX . "'SELEC 'SECRET-CANARY' FROM users' at line 1",
            self::SYNTAX . "'?' at line 1",
        ];
        yield 'multi-line syntax error' => [
            self::SYNTAX . "'x\n 'SECRET-CANARY'' at line 3\n\tat PDO.query(a.php:1)",
            self::SYNTAX . "'?' at line 3\n\tat PDO.query(a.php:1)",
        ];
        yield 'truncated syntax error' => [self::SYNTAX . "'SELEC 'SECRET-CANARY", self::SYNTAX . "'?'"];
        yield 'duplicate entry' => [
            self::DUPLICATE . "'SECRET-CANARY' for key 'uniq.uv'",
            self::DUPLICATE . "'?' for key 'uniq.uv'",
        ];
        yield 'duplicate entry with quotes' => [
            self::DUPLICATE . "'O'SECRET-CANARY' for key 'uniq.uv'",
            self::DUPLICATE . "'?' for key 'uniq.uv'",
        ];
        yield 'every echo in a chain' => [
            "A: Duplicate entry 'SECRET-CANARY-1' for key 'k'\n"
                . "Caused by: B: Duplicate entry 'SECRET-CANARY-2' for key 'k'",
            "A: Duplicate entry '?' for key 'k'\nCaused by: B: Duplicate entry '?' for key 'k'",
        ];
        yield 'truncated duplicate entry' => [self::DUPLICATE . "'SECRET-CANARY", self::DUPLICATE . "'?'"];
        yield 'truncated value' => [
            "SQLSTATE[22007]: 1292 Truncated incorrect DOUBLE value: 'SECRET-CANARY'",
            "SQLSTATE[22007]: 1292 Truncated incorrect DOUBLE value: '?'",
        ];
        yield 'incorrect integer' => [
            "1366 Incorrect integer value: 'SECRET-CANARY' for column 'n' at row 1",
            "1366 Incorrect integer value: '?' for column 'n' at row 1",
        ];
        yield 'incorrect datetime' => [
            "1292 Incorrect datetime value: 'SECRET-CANARY' for column 'd' at row 1",
            "1292 Incorrect datetime value: '?' for column 'd' at row 1",
        ];
        yield 'incorrect string' => [
            "1366 Incorrect string value: '\\xF0\\x9FSECRET-CANARY' for column 'c'",
            "1366 Incorrect string value: '?' for column 'c'",
        ];
        yield 'incorrect value with a quote' => [
            "1366 Incorrect integer value: 'O'SECRET-CANARY' for column 'n' at row 1",
            "1366 Incorrect integer value: '?' for column 'n' at row 1",
        ];
        yield 'truncated value with a quote' => [
            "1292 Truncated incorrect INTEGER value: 'O'SECRET-CANARY'",
            "1292 Truncated incorrect INTEGER value: '?'",
        ];
        yield 'truncated value in a stack trace' => [
            "A: 1292 Truncated incorrect DOUBLE value: 'a'SECRET-CANARY'\n\tat PDO.exec(a.php:1)",
            "A: 1292 Truncated incorrect DOUBLE value: '?'\n\tat PDO.exec(a.php:1)",
        ];
        yield 'truncated value over two lines' => [
            "1292 Truncated incorrect DOUBLE value: 'a\nSECRET-CANARY'",
            "1292 Truncated incorrect DOUBLE value: '?'",
        ];
        yield 'cut off incorrect value' => [
            "1366 Incorrect integer value: 'SECRET-CANARY",
            "1366 Incorrect integer value: '?'",
        ];
        yield 'every incorrect value in a chain' => [
            "A: Incorrect integer value: 'SECRET-CANARY-1' for column 'n'\n"
                . "Caused by: B: Truncated incorrect DOUBLE value: 'SECRET-CANARY-2'",
            "A: Incorrect integer value: '?' for column 'n'\n"
                . "Caused by: B: Truncated incorrect DOUBLE value: '?'",
        ];
        yield 'truncated value of a sized character type' => [
            'SQLSTATE[22007]: Invalid datetime format: 1292 Truncated incorrect CHAR(3) value: '
                . "'SECRET-CANARY-long'",
            "SQLSTATE[22007]: Invalid datetime format: 1292 Truncated incorrect CHAR(3) value: '?'",
        ];
        yield 'truncated value of a sized binary type' => [
            'SQLSTATE[22007]: Invalid datetime format: 1292 Truncated incorrect BINARY(3) value: '
                . "'SECRET-CANARY-long'",
            "SQLSTATE[22007]: Invalid datetime format: 1292 Truncated incorrect BINARY(3) value: '?'",
        ];
        yield 'incorrect value for a function in a stack trace' => [
            'PDOException: SQLSTATE[HY000]: General error: 1411 Incorrect datetime value: '
                . "'O'SECRET-CANARY' for function str_to_date\n\tat PDOStatement.execute(Repo.php:42)\n"
                . 'Caused by: RuntimeException: x',
            'PDOException: SQLSTATE[HY000]: General error: 1411 Incorrect datetime value: '
                . "'?' for function str_to_date\n\tat PDOStatement.execute(Repo.php:42)\n"
                . 'Caused by: RuntimeException: x',
        ];
        yield 'text that is not an echo of a value' => [
            "Incorrect password for user 'admin'. Incorrect API key value: rejected",
            "Incorrect password for user 'admin'. Incorrect API key value: rejected",
        ];
        yield 'postgres key' => [
            'DETAIL:  Key (email)=(SECRET-CANARY) already exists.',
            'DETAIL:  Key (email)=(?) already exists.',
        ];
        yield 'postgres key with parentheses' => [
            'DETAIL:  Key (lower(email))=(a(b)SECRET-CANARY) is not present in table "users".',
            'DETAIL:  Key (lower(email))=(?) is not present in table "users".',
        ];
        yield 'postgres composite key' => [
            'Key (a, b)=(1, SECRET-CANARY) is still referenced from table "t".',
            'Key (a, b)=(?) is still referenced from table "t".',
        ];
        yield 'postgres exclusion' => [
            'Key (a)=(SECRET-CANARY-1) conflicts with existing key (a)=(SECRET-CANARY-2).',
            'Key (a)=(?) conflicts with existing key (a)=(?).',
        ];
        yield 'truncated postgres key' => ['Key (email)=(SECRET-CANARY', 'Key (email)=(?)'];
        yield 'statement suffix' => [
            "Mysqli error, query was: SELECT 'SECRET-CANARY'\nsecond SECRET-CANARY",
            'Mysqli error, query was: ?',
        ];
        yield 'parameters suffix' => [
            "An exception occurred while executing 'SELECT ?' with params [\"SECRET-CANARY\"]:\n\nSQLSTATE",
            "An exception occurred while executing 'SELECT ?' with params ?",
        ];
        yield 'deadlock' => [
            'SQLSTATE[40001]: Serialization failure: 1213 Deadlock found when trying to get lock; try restarting',
            'SQLSTATE[40001]: Serialization failure: 1213 Deadlock found when trying to get lock; try restarting',
        ];
    }

    #[DataProvider('echoProvider')]
    public function testRemovesValuesEchoedByTheServer(string $text, string $expected): void
    {
        self::assertSame($expected, DatabaseErrorRedactor::redactEchoes($text));
    }

    public static function quotedProvider(): Generator
    {
        yield 'names' => ["1146 Table 'd14.nope' doesn't exist", "1146 Table '?' doesn't exist"];
        yield 'contraction before a value' => [
            "Can't write 'SECRET-CANARY' and 'x'",
            "Can't write '?' and '?'",
        ];
        yield 'apostrophe inside a value' => ["Incorrect value: 'O'SECRET-CANARY' here", "Incorrect value: '?' here"];
        yield 'escaped quote' => ["Incorrect value: 'a\\'SECRET-CANARY' here", "Incorrect value: '?' here"];
        yield 'binary literal' => ["Incorrect value: X'SECRET-CANARY' here", "Incorrect value: X'?' here"];
        yield 'truncated value' => ["Incorrect value: 'SECRET-CANARY", "Incorrect value: '?'"];
        yield 'empty value' => ["Incorrect value: '' for 'x'", "Incorrect value: '?' for '?'"];
    }

    #[DataProvider('quotedProvider')]
    public function testRemovesQuotedValues(string $text, string $expected): void
    {
        self::assertSame($expected, DatabaseErrorRedactor::redactQuotedValues($text));
    }
}
