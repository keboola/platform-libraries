<?php

declare(strict_types=1);

namespace Keboola\MessengerBundle\Tests\ConnectionEvent\ApplicationEvent\Storage;

use InvalidArgumentException;
use Keboola\MessengerBundle\ConnectionEvent\ApplicationEvent\ApplicationEventFactory;
use Keboola\MessengerBundle\ConnectionEvent\ApplicationEvent\Storage\ComponentConfigurationDeletedEvent;
use PHPUnit\Framework\TestCase;

class ComponentConfigurationDeletedEventTest extends TestCase
{
    private const EVENT_MESSAGE_DATA = [
        'data' => [
            'name' => 'storage.componentConfigurationDeleted',
            'uuid' => 'uuid-123',
            'idProject' => 123,
            'idAccessToken' => 456,
            'accessTokenName' => 'access-token-name',
            'objectId' => 'object-id-123',
            'objectType' => 'configuration',
            'objectName' => 'My Kafka Data Destination',
            'message' => 'Component configuration deleted',
            'params' => [
                'component' => 'keboola.wr-kafka',
                'configurationId' => '01k0vea53rhcw3anmg57w2k2aj',
                'name' => 'My Kafka Data Destination',
                'version' => 6,
            ],
            'idBranch' => 789,
        ],
    ];

    private const EVENT_MESSAGE_DATA_ACTOR_NO_TOKEN = [
        'data' => [
            'name' => 'storage.componentConfigurationDeleted',
            'uuid' => 'uuid-123',
            'idProject' => 123,
            'objectId' => 'object-id-123',
            'objectType' => 'configuration',
            'objectName' => 'My Kafka Data Destination',
            'message' => 'Component configuration deleted',
            'params' => [
                'component' => 'keboola.wr-kafka',
                'configurationId' => '01k0vea53rhcw3anmg57w2k2aj',
                'name' => 'My Kafka Data Destination',
                'version' => 6,
            ],
            'idBranch' => 789,
            'actor' => [
                'type' => 'token',
                'id' => '456',
                'tokenId' => 456,
                'adminId' => 42,
                'name' => 'access-token-name',
                'projectId' => 123,
                'credentialName' => null,
                'rootSessionId' => null,
                'manageToken' => null,
            ],
        ],
    ];

    public function testDecodeFromEvent(): void
    {
        $eventFactory = new ApplicationEventFactory();
        $event = $eventFactory->createEventFromArray(self::EVENT_MESSAGE_DATA);

        self::assertInstanceOf(ComponentConfigurationDeletedEvent::class, $event);
        self::assertSame('uuid-123', $event->getId());
    }

    public function testDecodeFromEventWithoutTokenIdWithActor(): void
    {
        $eventFactory = new ApplicationEventFactory();
        $event = $eventFactory->createEventFromArray(self::EVENT_MESSAGE_DATA_ACTOR_NO_TOKEN);

        self::assertInstanceOf(ComponentConfigurationDeletedEvent::class, $event);
        self::assertNull($event->accessTokenId);
        self::assertNull($event->accessTokenName);
        self::assertNotNull($event->actor);
        self::assertSame('token', $event->actor['type']);
    }

    public function testCreateFromArray(): void
    {
        $event = ComponentConfigurationDeletedEvent::fromArray(self::EVENT_MESSAGE_DATA['data']);

        self::assertSame('uuid-123', $event->uuid);
        self::assertSame(123, $event->projectId);
        self::assertSame(456, $event->accessTokenId);
        self::assertSame('access-token-name', $event->accessTokenName);
        self::assertSame('object-id-123', $event->objectId);
        self::assertSame('configuration', $event->objectType);
        self::assertSame('My Kafka Data Destination', $event->objectName);
        self::assertSame('Component configuration deleted', $event->message);
        self::assertSame([
            'component' => 'keboola.wr-kafka',
            'configurationId' => '01k0vea53rhcw3anmg57w2k2aj',
            'name' => 'My Kafka Data Destination',
            'version' => 6,
        ], $event->params);
        self::assertSame(789, $event->idBranch);
        self::assertSame('keboola.wr-kafka', $event->component);
        self::assertSame('01k0vea53rhcw3anmg57w2k2aj', $event->configurationId);
        self::assertNull($event->actor);
    }

    public function testCreateFromArrayWithoutTokenIdWithActor(): void
    {
        $event = ComponentConfigurationDeletedEvent::fromArray(self::EVENT_MESSAGE_DATA_ACTOR_NO_TOKEN['data']);

        self::assertSame('uuid-123', $event->uuid);
        self::assertSame(123, $event->projectId);
        self::assertNull($event->accessTokenId);
        self::assertNull($event->accessTokenName);
        self::assertSame('object-id-123', $event->objectId);
        self::assertSame('configuration', $event->objectType);
        self::assertSame('My Kafka Data Destination', $event->objectName);
        self::assertSame('Component configuration deleted', $event->message);
        self::assertSame(789, $event->idBranch);
        self::assertSame('keboola.wr-kafka', $event->component);
        self::assertSame('01k0vea53rhcw3anmg57w2k2aj', $event->configurationId);
        self::assertSame(self::EVENT_MESSAGE_DATA_ACTOR_NO_TOKEN['data']['actor'], $event->actor);

        $array = $event->toArray();
        self::assertNull($array['idAccessToken']);
        self::assertNull($array['accessTokenName']);
        self::assertSame(self::EVENT_MESSAGE_DATA_ACTOR_NO_TOKEN['data']['actor'], $array['actor']);
    }

    public function testCreateFromArrayWithInvalidName(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(
            'Keboola\MessengerBundle\ConnectionEvent\ApplicationEvent\Storage\ComponentConfigurationDeletedEvent ' .
            'expects event name "storage.componentConfigurationDeleted" but is "foo"',
        );

        ComponentConfigurationDeletedEvent::fromArray([
            'name' => 'foo',
        ]);
    }

    public function testToArray(): void
    {
        $event = ComponentConfigurationDeletedEvent::fromArray(self::EVENT_MESSAGE_DATA['data']);

        self::assertSame([
            'name' => 'storage.componentConfigurationDeleted',
            'uuid' => 'uuid-123',
            'idProject' => 123,
            'idAccessToken' => 456,
            'accessTokenName' => 'access-token-name',
            'objectId' => 'object-id-123',
            'objectType' => 'configuration',
            'objectName' => 'My Kafka Data Destination',
            'message' => 'Component configuration deleted',
            'params' => [
                'component' => 'keboola.wr-kafka',
                'configurationId' => '01k0vea53rhcw3anmg57w2k2aj',
                'name' => 'My Kafka Data Destination',
                'version' => 6,
            ],
            'idBranch' => 789,
            'actor' => null,
        ], $event->toArray());
    }
}
