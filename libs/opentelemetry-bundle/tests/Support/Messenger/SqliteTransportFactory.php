<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use Doctrine\DBAL\DriverManager;
use Symfony\Component\Messenger\Bridge\Doctrine\Transport\Connection;
use Symfony\Component\Messenger\Bridge\Doctrine\Transport\DoctrineTransport;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Symfony\Component\Messenger\Transport\TransportFactoryInterface;
use Symfony\Component\Messenger\Transport\TransportInterface;

/**
 * The Doctrine transport on a SQLite file, without DoctrineBundle: `sqlite-test:///path/to/the/file`.
 *
 * @implements TransportFactoryInterface<TransportInterface>
 */
class SqliteTransportFactory implements TransportFactoryInterface
{
    private const SCHEME = 'sqlite-test://';

    /**
     * @param array<mixed> $options
     */
    public function createTransport(string $dsn, array $options, SerializerInterface $serializer): TransportInterface
    {
        $queue = is_string($options['transport_name'] ?? null) ? $options['transport_name'] : 'default';
        $connection = new Connection(
            ['queue_name' => $queue] + Connection::buildConfiguration('doctrine://default'),
            DriverManager::getConnection(['driver' => 'pdo_sqlite', 'path' => substr($dsn, strlen(self::SCHEME))]),
        );

        return new DoctrineTransport($connection, $serializer);
    }

    /**
     * @param array<mixed> $options
     */
    public function supports(string $dsn, array $options): bool
    {
        return str_starts_with($dsn, self::SCHEME);
    }
}
