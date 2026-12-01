<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use Closure;
use Doctrine\DBAL\DriverManager;
use GuzzleHttp\Client;
use GuzzleHttp\Exception\GuzzleException;
use Keboola\OpenTelemetryBundle\Tracing\Spans;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanContext;
use PDO;
use PDOException;
use Psr\Log\LoggerInterface;
use RuntimeException;
use Symfony\Component\HttpClient\HttpClient;
use Symfony\Contracts\HttpClient\Exception\ExceptionInterface as HttpClientExceptionInterface;
use Throwable;

/**
 * The work of one request, message, command or script: HTTP calls and statements on MySQL, with a canary in every
 * place where an application can hold a secret. It ends with an exception that nothing here catches.
 */
class Scenario
{
    public function __construct(private readonly LoggerInterface $logger)
    {
    }

    /**
     * While the application starts.
     */
    public static function register(): void
    {
        Spans::traceMethod(
            Job::class,
            'step',
            static function (mixed $job, array $arguments): array {
                /** @var array{non-empty-string, array<non-empty-string, string>} $arguments */
                return ['name' => $arguments[0], 'attributes' => $arguments[1]];
            },
        );
    }

    public function run(): never
    {
        $this->logger->info(
            'Starting with ' . Canaries::get('log.message'),
            ['password' => Canaries::get('log.context')],
        );

        $job = new Job();
        $this->callHttp($job);
        $this->useDatabase($job);
        $this->traceMethods($job);
        $this->recordEventAndLink();
        $this->fail();
    }

    private function callHttp(Job $job): void
    {
        $guzzle = new Client(['timeout' => 10]);
        $guzzle->get($this->url('ok', 'out'), ['headers' => [
            'Authorization' => 'Bearer ' . Canaries::get('out.header.authorization'),
            'Cookie' => 'session=' . Canaries::get('out.header.cookie'),
            'X-StorageApi-Token' => Canaries::get('out.header.token'),
            'X-Api-Key' => Canaries::get('out.header.apikey'),
            'X-Note' => Canaries::get('out.header.plain'),
            'User-Agent' => 'canary-client ' . Canaries::get('out.useragent'),
        ]]);

        // the exception of Guzzle repeats the URL and the start of the response body
        $this->catch(fn() => $job->call(function () use ($guzzle): void {
            try {
                $guzzle->get($this->url('fail', 'out'));
            } catch (Throwable $e) {
                throw new RuntimeException('Webhook ' . $this->url('webhook', 'wrapped') . ' failed', 0, $e);
            }
        }));

        $this->catch(fn() => $job->call(function (): void {
            HttpClient::create()->request('GET', $this->url('fail', 'client'))->getContent();
        }));

        // nothing passes this exception on, so only the rules for client spans apply to it
        $this->catch(fn() => $guzzle->get($this->url('fail-client', 'out')));

        // nothing listens on port 1
        $this->catch(static fn() => $guzzle->get(sprintf(
            'http://user:%s@127.0.0.1:1/%s?token=%s',
            Canaries::get('unreachable.userinfo'),
            Canaries::get('unreachable.path'),
            Canaries::get('unreachable.query'),
        )));
    }

    private function useDatabase(Job $job): void
    {
        $this->catch(fn() => new PDO($this->dsn(), $this->env('TEST_DATABASE_USER'), Canaries::get('db.password')));

        $pdo = new PDO($this->dsn(), $this->env('TEST_DATABASE_USER'), $this->env('TEST_DATABASE_PASSWORD'));
        $pdo->exec("SET SESSION sql_mode = 'STRICT_ALL_TABLES'");
        $pdo->exec('DROP TABLE IF EXISTS canary');
        $pdo->exec('CREATE TABLE canary (id INT AUTO_INCREMENT PRIMARY KEY, email VARCHAR(190) UNIQUE, n INT)');

        $pdo->query(sprintf(
            "SELECT id FROM canary WHERE email = '%s' OR email = \"%s\" OR email = 0x%s OR n = %s /* %s */ -- %s",
            Canaries::get('sql.single'),
            Canaries::get('sql.double'),
            Canaries::get('sql.hex'),
            Canaries::get('sql.number'),
            Canaries::get('sql.comment'),
            Canaries::get('sql.line_comment'),
        ));
        $select = $pdo->prepare(sprintf(
            "SELECT id FROM canary WHERE email = ? OR email = '%s'",
            Canaries::get('sql.prepared'),
        ));
        $select->execute([Canaries::get('sql.parameter')]);
        $select->fetchAll();

        $insert = $pdo->prepare('INSERT INTO canary (email) VALUES (?)');
        $insert->execute([Canaries::get('db.duplicate')]);
        $this->catch(static fn() => $insert->execute([Canaries::get('db.duplicate')]));
        $this->catch(static fn() => $pdo->query(sprintf(
            "SELECT id FROM canary WHERE AND email = '%s'",
            Canaries::get('db.syntax'),
        )));
        $this->catch(static fn() => $pdo->prepare('INSERT INTO canary (n) VALUES (?)')
            ->execute([Canaries::get('db.integer')]));
        $this->catch(static fn() => $pdo->prepare('UPDATE canary SET n = 1 WHERE n = ?')
            ->execute([Canaries::get('db.truncated')]));

        // the errors of the database on spans that are not of the database
        foreach ([
            static fn() => $insert->execute([Canaries::get('db.duplicate')]),
            static fn() => $pdo->query(sprintf(
                "SELECT id FROM canary WHERE AND email = '%s'",
                Canaries::get('echo.syntax'),
            )),
            static fn() => $pdo->prepare('INSERT INTO canary (n) VALUES (?)')
                ->execute([Canaries::get('echo.integer')]),
            static fn() => $pdo->prepare('UPDATE canary SET n = 1 WHERE n = ?')
                ->execute([Canaries::get('echo.truncated')]),
            // an error that repeats a value, and is none of those that the package knows
            static fn() => $pdo->prepare('SELECT EXTRACTVALUE(1, CONCAT(0x7e, ?))')
                ->execute([Canaries::get('db.other')]),
        ] as $statement) {
            $this->catch(static fn() => $job->call(static function () use ($statement): void {
                $statement();
            }));
        }
    }

    private function traceMethods(Job $job): void
    {
        $job->report(
            $this->url('report', 'attribute'),
            sprintf("SELECT '%s'", Canaries::get('attribute.sql')),
            'kbc_sapi_' . Canaries::get('attribute.token'),
            Canaries::get('attribute.plain'),
        );
        $job->step(
            sprintf(
                'step %s kbc_sapi_%s %s',
                $this->url('step', 'name'),
                Canaries::get('name.token'),
                Canaries::get('name.plain'),
            ),
            [
                'my-app.target' => $this->url('step', 'traced'),
                'my-app.token' => 'kbc_sapi_' . Canaries::get('traced.token'),
                'db.query.text' => sprintf("SELECT '%s'", Canaries::get('traced.sql')),
                'my-app.note' => Canaries::get('traced.plain'),
            ],
        );
    }

    /**
     * The name of an event and the attributes of a link, which no instrumentation of the scenario records.
     */
    private function recordEventAndLink(): void
    {
        $linked = SpanContext::create(bin2hex(random_bytes(16)), bin2hex(random_bytes(8)));
        $span = Globals::tracerProvider()->getTracer('test')->spanBuilder('event and link')
            ->addLink($linked, ['my-app.url' => $this->url('link', 'link')])
            ->startSpan();
        $span->addEvent(sprintf(
            'sent %s kbc_sapi_%s',
            $this->url('event', 'event'),
            Canaries::get('event.token'),
        ));
        $span->end();
    }

    private function fail(): never
    {
        $connection = DriverManager::getConnection([
            'driver' => 'pdo_mysql',
            'host' => $this->env('TEST_DATABASE_HOST'),
            'port' => (int) $this->env('TEST_DATABASE_PORT'),
            'user' => $this->env('TEST_DATABASE_USER'),
            'password' => $this->env('TEST_DATABASE_PASSWORD'),
            'dbname' => $this->env('TEST_DATABASE_DB'),
        ]);
        $connection->insert('canary', ['email' => Canaries::get('db.final')]);
        try {
            $connection->insert('canary', ['email' => Canaries::get('db.final')]);
        } catch (Throwable $e) {
            throw new RuntimeException(sprintf(
                'Import from %s with kbc_sapi_%s failed for %s',
                $this->url('import', 'exception'),
                Canaries::get('exception.token'),
                Canaries::get('exception.plain'),
            ), 0, $e);
        }

        throw new RuntimeException('The second insert of the same row passed');
    }

    /**
     * A URL of the target of the test, with canaries in its user info, path and query.
     */
    private function url(string $path, string $canaries): string
    {
        return sprintf(
            'http://user:%s@%s/%s/%s?token=%s&q=%s',
            Canaries::get($canaries . '.userinfo'),
            $this->env('CANARY_TARGET'),
            $path,
            Canaries::get($canaries . '.path'),
            Canaries::get($canaries . '.query'),
            Canaries::get($canaries . '.query'),
        );
    }

    private function dsn(): string
    {
        return sprintf(
            'mysql:host=%s;port=%s;dbname=%s',
            $this->env('TEST_DATABASE_HOST'),
            $this->env('TEST_DATABASE_PORT'),
            $this->env('TEST_DATABASE_DB'),
        );
    }

    private function env(string $name): string
    {
        $value = getenv($name);

        return is_string($value) ? $value : throw new RuntimeException('The test set no ' . $name);
    }

    /**
     * @param Closure(): mixed $work which must fail
     */
    private function catch(Closure $work): void
    {
        try {
            $work();
        } catch (GuzzleException | HttpClientExceptionInterface | PDOException | RuntimeException) {
            return;
        }

        throw new RuntimeException('A call of the scenario passed, which must fail');
    }
}
