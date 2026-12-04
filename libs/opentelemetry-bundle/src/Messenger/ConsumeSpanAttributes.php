<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Messenger;

use AymDev\MessengerAzureBundle\Messenger\Stamp\AzureMessageStamp;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\SDK\Trace\ReadableSpanInterface;
use PetitPress\GpsMessengerBundle\Transport\Stamp\GpsReceivedStamp;
use Symfony\Component\Messenger\Bridge\AmazonSqs\Transport\AmazonSqsReceivedStamp;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\MessageBusInterface;
use Symfony\Component\Messenger\Stamp\ReceivedStamp;
use Symfony\Component\Messenger\Stamp\SentToFailureTransportStamp;

use function OpenTelemetry\Instrumentation\hook;

/**
 * Adds the attributes of the semantic conventions for messaging to the CONSUMER span that the instrumentation of
 * contrib starts around a received message: one of a worker, or one of a `sync://` transport (record 0041).
 *
 * @internal
 */
final class ConsumeSpanAttributes
{
    private const CONTRIB_SCOPE = 'io.opentelemetry.contrib.php.symfony_messenger';

    /** @var array<class-string, string> the system, by the stamp that the receiver of its transport adds */
    private const SYSTEMS = [
        AmazonSqsReceivedStamp::class => 'aws_sqs',
        GpsReceivedStamp::class => 'gcp_pubsub',
        AzureMessageStamp::class => 'servicebus',
    ];

    public static function register(): void
    {
        if (!function_exists('OpenTelemetry\Instrumentation\hook')) {
            return;
        }

        hook(MessageBusInterface::class, 'dispatch', pre: static function ($bus, $params): void {
            self::describe(is_array($params) ? ($params[0] ?? null) : null);
        });
    }

    public static function describe(mixed $message): void
    {
        $received = $message instanceof Envelope ? $message->last(ReceivedStamp::class) : null;
        if (!$message instanceof Envelope || !$received instanceof ReceivedStamp) {
            return;
        }

        $span = Span::getCurrent();
        if (!$span instanceof ReadableSpanInterface
            || $span->getKind() !== SpanKind::KIND_CONSUMER
            || $span->getInstrumentationScope()->getName() !== self::CONTRIB_SCOPE
        ) {
            return;
        }

        $span->setAttribute('messaging.operation.type', 'process');
        $span->setAttribute('messaging.operation.name', 'process');
        $span->setAttribute('messaging.destination.name', $received->getTransportName());
        $system = self::system($message);
        if ($system !== null) {
            $span->setAttribute('messaging.system', $system);
        }
    }

    private static function system(Envelope $envelope): ?string
    {
        // the stamp of a receiver can travel with the message to a transport of another broker
        if ($envelope->last(SentToFailureTransportStamp::class) !== null) {
            return null;
        }

        $systems = [];
        foreach (self::SYSTEMS as $class => $system) {
            if ($envelope->last($class) !== null) {
                $systems[] = $system;
            }
        }

        // two brokers: one of the stamps came with the message, and which one is not known
        return count($systems) === 1 ? $systems[0] : null;
    }
}
