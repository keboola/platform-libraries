<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use AsyncAws\Core\Test\ResultMockFactory;
use AsyncAws\Sqs\Result\ReceiveMessageResult;
use AsyncAws\Sqs\Result\SendMessageResult;
use AsyncAws\Sqs\SqsClient;
use AsyncAws\Sqs\ValueObject\Message as SqsMessage;
use AsyncAws\Sqs\ValueObject\MessageAttributeValue;
use AymDev\MessengerAzureBundle\Messenger\Transport\AzureTransport;
use Doctrine\DBAL\DriverManager;
use Google\Cloud\PubSub\Message as PubSubMessage;
use Google\Cloud\PubSub\PubSubClient;
use Google\Cloud\PubSub\Subscription;
use Google\Cloud\PubSub\Topic;
use Keboola\OpenTelemetryBundle\Tests\Unit\Messenger\TransportRoundTripTest;
use PetitPress\GpsMessengerBundle\Transport\GpsConfigurationInterface;
use PetitPress\GpsMessengerBundle\Transport\GpsReceiver;
use PetitPress\GpsMessengerBundle\Transport\GpsSender;
use RuntimeException;
use Symfony\Component\HttpClient\MockHttpClient;
use Symfony\Component\HttpClient\Response\MockResponse;
use Symfony\Component\Messenger\Bridge\AmazonSqs\Transport\AmazonSqsReceiver;
use Symfony\Component\Messenger\Bridge\AmazonSqs\Transport\AmazonSqsSender;
use Symfony\Component\Messenger\Bridge\AmazonSqs\Transport\Connection as SqsConnection;
use Symfony\Component\Messenger\Bridge\Doctrine\Transport\Connection as DoctrineConnection;
use Symfony\Component\Messenger\Bridge\Doctrine\Transport\DoctrineTransport;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\InMemory\InMemoryTransport;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * Sends a message with one serializer through a transport and receives it with another one.
 */
class Transports
{
    public static function sqs(
        TransportRoundTripTest $test,
        SerializerInterface $sender,
        SerializerInterface $receiver,
        Envelope $envelope,
    ): Envelope {
        /** @var array{MessageBody?: string, MessageAttributes?: array<string, MessageAttributeValue>} $sent */
        $sent = [];
        $client = $test->double(SqsClient::class);
        $client->method('sendMessage')->willReturnCallback(
            static function (array $request) use (&$sent): SendMessageResult {
                /** @var array{MessageBody?: string, MessageAttributes?: array<string, MessageAttributeValue>} $request */
                $sent = $request;

                /** @var SendMessageResult $result the oldest versions declare a plain Result */
                $result = ResultMockFactory::create(SendMessageResult::class);

                return $result;
            },
        );
        $client->method('receiveMessage')->willReturnCallback(
            static function () use (&$sent): ReceiveMessageResult {
                /** @var ReceiveMessageResult $result */
                $result = ResultMockFactory::create(ReceiveMessageResult::class, ['Messages' => [new SqsMessage([
                    'MessageId' => '1',
                    'ReceiptHandle' => 'receipt',
                    'Body' => $sent['MessageBody'] ?? '',
                    'MessageAttributes' => $sent['MessageAttributes'] ?? [],
                ])]]);

                return $result;
            },
        );
        $connection = new SqsConnection(
            ['queue_name' => 'queue', 'auto_setup' => false],
            $client,
            'https://sqs.example/queue',
        );

        (new AmazonSqsSender($connection, $sender))->send($envelope);

        return self::first((new AmazonSqsReceiver($connection, $receiver))->get());
    }

    public static function pubSub(
        TransportRoundTripTest $test,
        SerializerInterface $sender,
        SerializerInterface $receiver,
        Envelope $envelope,
    ): Envelope {
        $data = '';
        $topic = $test->double(Topic::class);
        $topic->method('publish')->willReturnCallback(static function (mixed $message) use (&$data): array {
            // an array in older versions of the client
            $data = $message instanceof PubSubMessage
                ? $message->data()
                : (is_array($message) && is_string($message['data'] ?? null) ? $message['data'] : '');

            return [];
        });
        $subscription = $test->double(Subscription::class);
        $subscription->method('pull')->willReturnCallback(static function () use (&$data): array {
            return [new PubSubMessage(['data' => $data])];
        });
        $client = $test->double(PubSubClient::class);
        $client->method('topic')->willReturn($topic);
        $client->method('subscription')->willReturn($subscription);
        $configuration = $test->double(GpsConfigurationInterface::class);
        $configuration->method('getTopicName')->willReturn('topic');
        $configuration->method('getSubscriptionName')->willReturn('subscription');

        (new GpsSender($client, $configuration, $sender))->send($envelope);

        return self::first((new GpsReceiver($client, $configuration, $receiver))->get());
    }

    public static function azureServiceBus(
        TransportRoundTripTest $test,
        SerializerInterface $sender,
        SerializerInterface $receiver,
        Envelope $envelope,
    ): Envelope {
        $body = '';
        $properties = [];
        $send = new MockHttpClient(static function (
            string $method,
            string $url,
            array $options,
        ) use (
            &$body,
            &$properties,
        ): MockResponse {
            $body = is_string($options['body'] ?? null) ? $options['body'] : '';
            /** @var array<string, list<string>> $headers */
            $headers = $options['normalized_headers'] ?? [];
            if (isset($headers['traceparent'])) {
                [$name, $value] = explode(': ', $headers['traceparent'][0], 2);
                $properties[] = sprintf('%s: "%s"', $name, $value);
            }

            return new MockResponse('', ['http_code' => 201]);
        }, 'https://bus.example/queue/');
        $receive = new MockHttpClient(static function () use (&$body, &$properties): MockResponse {
            return new MockResponse($body, [
                'http_code' => 201,
                'response_headers' => [
                    'BrokerProperties: {"MessageId":"1","LockToken":"lock","SequenceNumber":1}',
                    'Location: https://bus.example/queue/messages/1/lock',
                    ...$properties,
                ],
            ]);
        }, 'https://bus.example/queue/');

        (new AzureTransport($sender, $send, $receive, AzureTransport::RECEIVE_MODE_PEEK_LOCK, 'queue'))
            ->send($envelope);

        return self::first(
            (new AzureTransport($receiver, $send, $receive, AzureTransport::RECEIVE_MODE_PEEK_LOCK, 'queue'))->get(),
        );
    }

    public static function doctrine(
        TransportRoundTripTest $test,
        SerializerInterface $sender,
        SerializerInterface $receiver,
        Envelope $envelope,
    ): Envelope {
        $connection = new DoctrineConnection(
            ['table_name' => 'messages', 'auto_setup' => true] + DoctrineConnection::buildConfiguration(
                'doctrine://default',
            ),
            DriverManager::getConnection(['driver' => 'pdo_sqlite', 'memory' => true]),
        );

        (new DoctrineTransport($connection, $sender))->send($envelope);

        return self::first((new DoctrineTransport($connection, $receiver))->get());
    }

    public static function inMemory(
        TransportRoundTripTest $test,
        SerializerInterface $sender,
        SerializerInterface $receiver,
        Envelope $envelope,
    ): Envelope {
        // one serializer of its own for each side
        $transport = new InMemoryTransport(new SplitSerializer($sender, $receiver));
        $transport->send($envelope);

        return self::first($transport->get());
    }

    /**
     * @param iterable<Envelope> $envelopes
     */
    private static function first(iterable $envelopes): Envelope
    {
        foreach ($envelopes as $envelope) {
            return $envelope;
        }

        throw new RuntimeException('Nothing received');
    }
}
