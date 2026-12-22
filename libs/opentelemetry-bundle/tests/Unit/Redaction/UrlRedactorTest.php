<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Redaction;

use Generator;
use Keboola\OpenTelemetryBundle\Redaction\UrlRedactor;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class UrlRedactorTest extends TestCase
{
    public static function textProvider(): Generator
    {
        yield 'user info, path, query and fragment' => [
            'Failed: https://user:SECRET-CANARY@host.test:8080/SECRET-CANARY?x=SECRET-CANARY#SECRET-CANARY now',
            'Failed: https://host.test:8080 now',
        ];
        yield 'in parentheses' => ['see (http://host.test/SECRET-CANARY).', 'see (http://host.test).'];
        yield 'host only in parentheses' => ['see (http://host.test).', 'see (http://host.test).'];
        yield 'in single quotes' => ["no 'http://host.test/SECRET-CANARY' here", "no 'http://host.test' here"];
        yield 'host only in single quotes' => ["no 'http://host.test' here", "no 'http://host.test' here"];
        yield 'quote inside the path' => [
            "`GET http://host.test/a?x=1'SECRET-CANARY` resulted",
            '`GET http://host.test` resulted',
        ];
        yield 'in double quotes' => ['"http://host.test/SECRET-CANARY", retry', '"http://host.test", retry'];
        yield 'JSON escaped' => [
            '{"url":"https:\/\/hooks.test\/services\/SECRET-CANARY"}',
            '{"url":"https:\/\/hooks.test"}',
        ];
        yield 'database DSN' => ['mysql://root:SECRET-CANARY@db:3306/app', 'mysql://db:3306'];
        yield 'DSN without a user' => ['redis://:SECRET-CANARY@cache', 'redis://cache'];
        yield 'key as the user' => ['sendgrid://SECRET-CANARY@default', 'sendgrid://default'];
        yield 'at sign in the password' => ['http://u:p@SECRET-CANARY@host.test/x', 'http://host.test'];
        yield 'IPv6' => ['http://[::1]:9200/SECRET-CANARY', 'http://[::1]:9200'];
        yield 'IPv6 host only' => ['to http://[::1] failed', 'to http://[::1] failed'];
        yield 'slash in the password' => ['http://user:SECRET/CANARY@host.test', 'http://[redacted]'];
        yield 'question mark in the password' => ['http://user:SECRET?CANARY@host.test', 'http://[redacted]'];
        yield 'two URLs' => [
            'from http://a.test/SECRET-CANARY to https://b.test?SECRET-CANARY',
            'from http://a.test to https://b.test',
        ];
        yield 'URL before a line break' => ["http://a.test/SECRET-CANARY\nbody", "http://a.test\nbody"];
        yield 'file URL' => ['file:///var/www/SECRET-CANARY', 'file://'];
        yield 'no URL' => ['Deadlock found; try again at 10:00', 'Deadlock found; try again at 10:00'];
    }

    #[DataProvider('textProvider')]
    public function testReducesUrlsInTextToTheOrigin(string $text, string $expected): void
    {
        self::assertSame($expected, UrlRedactor::redactInText($text));
    }

    /**
     * @return iterable<string, array{string, string}>
     */
    public static function requestUrlProvider(): iterable
    {
        yield 'user info' => ['https://a:SECRET-CANARY@api.test/jobs/1', 'https://api.test/jobs/1'];
        yield 'secret keys' => [
            'https://api.test/jobs?token=SECRET-CANARY&limit=10&X-Amz-Signature=SECRET-CANARY&sig=SECRET-CANARY',
            'https://api.test/jobs?token=[redacted]&limit=10&X-Amz-Signature=[redacted]&sig=[redacted]',
        ];
        yield 'path and query only' => ['/cb?code=SECRET-CANARY&page=2', '/cb?code=[redacted]&page=2'];
        yield 'fragment' => [
            'https://api.test/cb#access_token=SECRET-CANARY',
            'https://api.test/cb#access_token=[redacted]',
        ];
        yield 'semicolon in a value' => ['/cb?token=a;SECRET-CANARY', '/cb?token=[redacted]'];
        yield 'URL in a value' => [
            '/cb?next=https%3A%2F%2Fu%3ASECRET-CANARY%40other.test%2FSECRET-CANARY&a=1',
            '/cb?next=https://other.test&a=1',
        ];
        yield 'relative URL in an encoded value' => [
            '/cb?rd=%2Fapp%3Ftoken%3DSECRET-CANARY&a=1',
            '/cb?rd=/app?token=[redacted]&a=1',
        ];
        yield 'relative URL in a raw value' => [
            '/cb?next=/x?token=SECRET-CANARY',
            '/cb?next=/x?token=[redacted]',
        ];
        yield 'relative URL with a code' => [
            '/cb?rd=%2Fapp%3Fcode%3DSECRET-CANARY',
            '/cb?rd=/app?code=[redacted]',
        ];
        yield 'relative URL with a fragment' => [
            '/cb?rd=%2Fapp%23access_token%3DSECRET-CANARY',
            '/cb?rd=/app#access_token=[redacted]',
        ];
        yield 'value with a harmless query is kept as it is' => ['/cb?rd=%2Fapp%3Fa%3D1', '/cb?rd=%2Fapp%3Fa%3D1'];
        yield 'ticketid is no secret' => ['/cb?ticketid=1', '/cb?ticketid=1'];
        yield 'relative URL whose query holds an absolute URL' => [
            '/cb?rd=%2Fapp%3Ftoken%3DSECRET-CANARY%26next%3Dhttps%3A%2F%2Fa.test',
            '/cb?rd=/app?token=[redacted]&next=https://a.test',
        ];
        yield 'relative URL with an absolute URL in its path' => [
            '/cb?rd=%2Fgo%2Fhttps%3A%2F%2Fu%3ASECRET-CANARY%40h.test%2Fx%3Fa%3D1',
            '/cb?rd=/go/https://h.test',
        ];
        yield 'ampersand in the path' => ['/a&b?code=SECRET-CANARY', '/a&b?code=[redacted]'];
        yield 'ampersand in the path, more pairs' => [
            '/a&b=1?code=SECRET-CANARY&page=2',
            '/a&b=1?code=[redacted]&page=2',
        ];
        yield 'ampersand in the path, fragment' => [
            '/a&b#access_token=SECRET-CANARY',
            '/a&b#access_token=[redacted]',
        ];
        yield 'ampersand in the path of an absolute URL' => [
            'https://u:SECRET-CANARY@h.test/a&b?code=SECRET-CANARY',
            'https://h.test/a&b?code=[redacted]',
        ];
        yield 'the path is not a query' => ['/a&token=SECRET-CANARY/x', '/a&token=SECRET-CANARY/x'];
        yield 'only the secret pair of a relative URL changes' => [
            '/cb?rd=%2Fapp%3Fpage%3D2%26token%3DSECRET-CANARY&a=1',
            '/cb?rd=/app?page=2&token=[redacted]&a=1',
        ];
        yield 'question mark in a value stays as it is' => ['/cb?q=what%3F&a=1', '/cb?q=what%3F&a=1'];
        yield 'query string in a value, a harmless pair stays' => [
            '/cb?next=a%26page%3D2',
            '/cb?next=a%26page%3D2',
        ];
        yield 'query string in a value, with a later question mark' => [
            '/cb?filter=a%26token%3DSECRET-CANARY%26next%3D%2Fx%3Fy%3D1',
            '/cb?filter=a&token=[redacted]&next=/x?y=1',
        ];
        yield 'query string in a value, with a later fragment' => [
            '/cb?f=x%26token%3DSECRET-CANARY%23frag',
            '/cb?f=x&token=[redacted]#frag',
        ];
        yield 'query string in a value, ending with a question mark' => [
            'https://h.test/a?b=c%26token%3DSECRET-CANARY%3Fz',
            'https://h.test/a?b=c&token=[redacted]',
        ];
        yield 'relative URL with a query string in its path, in a value' => [
            '/cb?state=ok&rd=%2Fapp%26token%3DSECRET-CANARY%3Fpage%3D2',
            '/cb?state=[redacted]&rd=/app&token=[redacted]',
        ];
        yield 'first pair of a query string in a value' => [
            '/cb?q=state%3Dopen%26page%3D2',
            '/cb?q=state=[redacted]&page=2',
        ];
        yield 'first pair of a query string in a value, with a later question mark' => [
            '/cb?q=token%3DSECRET-CANARY%3Fx%3D1',
            '/cb?q=token=[redacted]',
        ];
        yield 'URL with a query in a text value is cut to the host' => [
            '/cb?msg=see%20https%3A%2F%2Fh.test%2Fdoc%3Fpage%3D2%20please',
            '/cb?msg=see https://h.test please',
        ];
        yield 'every equals sign of a chain uses one level' => [
            '/cb?a=b=c=d=e?token=SECRET-CANARY',
            '/cb?a=b=c=d=e?token=SECRET-CANARY',
        ];
        yield 'query string in a value, a secret pair goes' => [
            '/cb?next=a%26token%3DSECRET-CANARY&page=2',
            '/cb?next=a&token=[redacted]&page=2',
        ];
        yield 'scheme in a later pair, raw' => [
            '/cb?rd=/app?token=SECRET-CANARY;next=https://a.test',
            '/cb?rd=/app?token=[redacted]',
        ];
        yield 'value that starts with a scheme is cut to the host' => [
            '/cb?rd=https%3A%2F%2Fa.test%2Fapp%3Ftoken%3DSECRET-CANARY',
            '/cb?rd=https://a.test',
        ];
        yield 'double encoded relative URL stays as it is' => [
            '/cb?rd=%252Fapp%253Ftoken%253DSECRET-CANARY',
            '/cb?rd=%252Fapp%253Ftoken%253DSECRET-CANARY',
        ];
        yield 'query string in a value' => [
            '/cb?q=a%3D1%26state%3Dopen',
            '/cb?q=a=1&state=[redacted]',
        ];
        yield 'three levels' => [
            '/cb?a=/w?b=/x?c=/y?token=SECRET-CANARY',
            '/cb?a=/w?b=/x?c=/y?token=[redacted]',
        ];
        yield 'space inside a nested absolute URL, encoded' => [
            '/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fa.test%2Fteam%2520folder%3Ftoken%3DSECRET-CANARY',
            '/cb?rd=/app?next=https://a.test',
        ];
        yield 'JSON state in a URL of a relative URL' => [
            '/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fidp.test%2Fauth%3Fstate%3D'
                . '%257B%2522csrf%2522%253A%2522TAIL%2522%257D',
            '/cb?rd=/app?next=https://idp.test',
        ];
        yield 'space in a password in a URL of a relative URL' => [
            '/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fa.test%2Fcb%3Fpassword%3Dmy%2520TAIL',
            '/cb?rd=/app?next=https://a.test',
        ];
        yield 'space in the user info in a URL of a relative URL' => [
            '/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fu%3Amy%2520TAIL%40a.test%2Fcb',
            '/cb?rd=/app?next=https://a.test',
        ];
        yield 'space inside a nested absolute URL, decoded' => [
            '/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fa.test%2Fteam%20folder%3Ftoken%3DSECRET-CANARY',
            '/cb?rd=/app?next=https://a.test folder?token=[redacted]',
        ];
        yield 'question mark after a secret key' => [
            '/cb?access_token?type=SECRET-CANARY',
            '/cb?access_token?type=[redacted]',
        ];
        yield 'question mark after a secret key, later pair' => [
            '/cb?a=1&access_token?type=SECRET-CANARY',
            '/cb?a=1&access_token?type=[redacted]',
        ];
        yield 'question mark after a secret key, in a value' => [
            '/cb?x=/y?access_token?type=SECRET-CANARY',
            '/cb?x=/y?access_token?type=[redacted]',
        ];
        yield 'question mark at the end of a secret key' => ['/cb?password?=SECRET-CANARY', '/cb?password?=[redacted]'];
        yield 'relative URL with a path that has a query in a value' => [
            '/cb?/app?code=SECRET-CANARY&page=2',
            '/cb?/app?code=[redacted]&page=2',
        ];
        yield 'relative URL with a harmless query, encoded' => [
            '/cb?rd=%2Foauth%2Ftoken%3Fpage%3D2',
            '/cb?rd=%2Foauth%2Ftoken%3Fpage%3D2',
        ];
        yield 'relative URL with a harmless query, raw' => ['/cb?rd=/token?page=2', '/cb?rd=/token?page=2'];
        yield 'four levels stay as they are' => [
            '/cb?a=/w?b=/x?c=/y?d=/z?token=SECRET-CANARY',
            '/cb?a=/w?b=/x?c=/y?d=/z?token=SECRET-CANARY',
        ];
        yield 'four encoded levels stay as they are' => [
            '/cb?a=%2Fw%3Fb%3D%2Fx%3Fc%3D%2Fy%3Fd%3D%2Fz%3Ftoken%3DSECRET-CANARY',
            '/cb?a=%2Fw%3Fb%3D%2Fx%3Fc%3D%2Fy%3Fd%3D%2Fz%3Ftoken%3DSECRET-CANARY',
        ];
    }

    public function testRedactsAQueryStringInAValueWithALaterQuestionMark(): void
    {
        self::assertSame(
            'filter=a&token=[redacted]&next=/x?y=1',
            UrlRedactor::redactQuery('filter=a%26token%3DSECRET-CANARY%26next%3D%2Fx%3Fy%3D1'),
        );
    }

    #[DataProvider('deepUrlProvider')]
    public function testDeepNestingIsCheap(string $url): void
    {
        $start = hrtime(true);
        UrlRedactor::redactRequestUrl($url);

        self::assertLessThan(1.0, (hrtime(true) - $start) / 1e9);
    }

    public static function deepUrlProvider(): Generator
    {
        yield 'raw' => ['/cb' . str_repeat('?a=', 11000)];
        yield 'encoded' => ['/cb?r=' . str_repeat('%3Fa%3D', 5000)];
    }

    /**
     * @return iterable<string, array{string, string}>
     */
    public static function innerUserInfoProvider(): iterable
    {
        yield 'in the path' => [
            'https://h.test/f/https://u:SECRET-CANARY@in.test/a',
            'https://h.test/f/https://in.test/a',
        ];
        yield 'in a key without a value' => [
            'https://h.test/p?https://u:SECRET-CANARY@in.test/a',
            'https://h.test/p?https://in.test/a',
        ];
        yield 'in the fragment' => [
            'https://h.test/p#https://u:SECRET-CANARY@in.test/a',
            'https://h.test/p#https://in.test/a',
        ];
        yield 'both' => [
            'https://a:SECRET-CANARY@h.test/f/https://c:SECRET-CANARY@in.test',
            'https://h.test/f/https://in.test',
        ];
        yield 'an ampersand in the first password' => ['https://a:b&SECRET-CANARY@h.test/p', 'https://h.test/p'];
        yield 'an at sign in the path' => ['https://h.test/users/a@b.cz', 'https://h.test/users/a@b.cz'];
        yield 'an at sign in the query' => ['https://h.test/p?email=a@b.cz', 'https://h.test/p?email=a@b.cz'];
        yield 'an at sign in a query without a path' => ['https://h.test?email=a@b.cz', 'https://h.test?email=a@b.cz'];
        yield 'a pair after a URL is no user info' => [
            '/p?next=https://a.test&password=pa@SECRET-CANARY',
            '/p?next=https://a.test&password=[redacted]',
        ];
        yield 'an at sign in a pair after a URL' => [
            '/p?next=https://a.test&email=a@b.cz',
            '/p?next=https://a.test&email=a@b.cz',
        ];
        yield 'a secret key after ://' => ['?://key=a@SECRET-CANARY', '?://key=[redacted]'];
        yield 'a secret key that is itself a URL' => [
            'https://h.test/p?https://password=pa@SECRET-CANARY',
            'https://h.test/p?https://password=[redacted]',
        ];
    }

    /**
     * @return iterable<string, array{string, string}>
     */
    public static function hostProvider(): iterable
    {
        yield 'a raw slash in a password' => ['https://user:pa/SECRET-CANARY@h.test/p', '[redacted]'];
        yield 'a raw question mark in a password' => ['https://user:pa?SECRET-CANARY@h.test/p', '[redacted]'];
        yield 'a raw hash in a password' => ['https://user:pa#SECRET-CANARY@h.test/p', '[redacted]'];
        yield 'a password that starts with a slash' => ['https://user:/SECRET-CANARY@h.test/p', '[redacted]'];
        $valid = [
            'http://my_service_1:8080/a', 'http://[::1]:8080/a', 'http://10.0.0.1/a', 'HTTPS://H.Test/a',
            'https://háčky.test/a', 'https://h.test:443', 'https://h.test', 'https://h.test?page=2',
            'file:///var/run/a', '/relative/a?page=2', 'relative/a',
        ];
        foreach ($valid as $url) {
            yield $url => [$url, $url];
        }
    }

    #[DataProvider('requestUrlProvider')]
    #[DataProvider('innerUserInfoProvider')]
    #[DataProvider('hostProvider')]
    public function testRedactsARequestUrl(string $url, string $expected): void
    {
        self::assertSame($expected, UrlRedactor::redactRequestUrl($url));
    }

    public static function secretKeyProvider(): Generator
    {
        $keys = [
            'token', 'access_token', 'refresh_token', 'client_secret', 'password', 'passwd', 'pwd', 'pass',
            'X-Amz-Credential', 'X-Amz-Security-Token', 'X-Goog-Signature', 'sig', 'signature', 'code',
            'code_verifier', 'state', 'key', 'apikey', 'api_key', 'api-key', 'x-api-key', 'otp', 'jwt', 'auth',
            'Authorization', 'userCode', 'device_code', 'filter%5Btoken%5D', '%74oken', 'access_key', 'accessKey',
            'private-key', 'encryption_key', 'AWSAccessKeyId', 'session', 'sessionid', 'session_id', 'sid',
            'PHPSESSID', 'filter[session]', 'authcode', 'auth_code', 'ticket', 'assertion', 'client_assertion',
            'samlresponse', 'SAMLResponse',
        ];
        foreach ($keys as $key) {
            yield $key => [$key];
        }
    }

    #[DataProvider('secretKeyProvider')]
    public function testHidesTheValueOfASecretQueryKey(string $key): void
    {
        self::assertSame($key . '=[redacted]', UrlRedactor::redactQuery($key . '=SECRET-CANARY'));
    }

    public function testKeepsOtherQueryValues(): void
    {
        $query = 'page=2&limit=10&componentId=keboola.ex&keyword=x&author=y&include=state&keys=a&sides=2'
            . '&sessions=3&sort[code]=';

        self::assertSame(
            'page=2&limit=10&componentId=keboola.ex&keyword=x&author=y&include=state&keys=a&sides=2'
            . '&sessions=3&sort[code]=[redacted]',
            UrlRedactor::redactQuery($query),
        );
    }
}
