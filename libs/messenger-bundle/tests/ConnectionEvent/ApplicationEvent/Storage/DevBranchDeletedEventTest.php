<?php

declare(strict_types=1);

namespace Keboola\MessengerBundle\Tests\ConnectionEvent\ApplicationEvent\Storage;

use InvalidArgumentException;
use Keboola\MessengerBundle\ConnectionEvent\ApplicationEvent\ApplicationEventFactory;
use Keboola\MessengerBundle\ConnectionEvent\ApplicationEvent\Storage\DevBranchDeletedEvent;
use PHPUnit\Framework\TestCase;

class DevBranchDeletedEventTest extends TestCase
{
    private const EVENT_MESSAGE_DATA = [
        'data' => [
            'name' => 'storage.devBranchDeleted',
            'uuid' => '01958fcb-6cf6-778b-ac16-fb7cd4f9ab3d',
            'idProject' => 456,
            'idAccessToken' => 789,
            'accessTokenName' => 'test@example.com',
            'objectId' => 741,
            'objectType' => 'devBranch',
            'objectName' => 'testName',
            'message' => 'testMessage',
            'params' => ['testParam' => 'testValue'],
        ],
    ];

    private const EVENT_MESSAGE_DATA_ACTOR_NO_TOKEN = [
        'data' => [
            'name' => 'storage.devBranchDeleted',
            'uuid' => '01958fcb-6cf6-778b-ac16-fb7cd4f9ab3d',
            'idProject' => 456,
            'objectId' => 741,
            'objectType' => 'devBranch',
            'objectName' => 'testName',
            'message' => 'testMessage',
            'params' => ['testParam' => 'testValue'],
            'actor' => [
                'type' => 'pat',
                'id' => '01958fcb-6cf6-778b-ac16-fb7cd4f9ab3e',
                'tokenId' => null,
                'adminId' => 42,
                'name' => 'test@example.com',
                'projectId' => 456,
                'credentialName' => 'CI pipeline',
                'rootSessionId' => '01958fcb-6cf6-778b-ac16-fb7cd4f9ab3f',
                'manageToken' => null,
            ],
        ],
    ];

    public function testDecodeFromEvent(): void
    {
        $eventFactory = new ApplicationEventFactory();
        $event = $eventFactory->createEventFromArray(self::EVENT_MESSAGE_DATA);

        self::assertInstanceOf(DevBranchDeletedEvent::class, $event);
        self::assertSame('01958fcb-6cf6-778b-ac16-fb7cd4f9ab3d', $event->uuid);
    }

    public function testDecodeFromEventWithoutTokenIdWithActor(): void
    {
        $eventFactory = new ApplicationEventFactory();
        $event = $eventFactory->createEventFromArray(self::EVENT_MESSAGE_DATA_ACTOR_NO_TOKEN);

        self::assertInstanceOf(DevBranchDeletedEvent::class, $event);
        self::assertNull($event->accessTokenId);
        self::assertNull($event->accessTokenName);
        self::assertNotNull($event->actor);
        self::assertSame('pat', $event->actor['type']);
    }

    public function testCreateFromArray(): void
    {
        $event = DevBranchDeletedEvent::fromArray(self::EVENT_MESSAGE_DATA['data']);

        self::assertSame('01958fcb-6cf6-778b-ac16-fb7cd4f9ab3d', $event->uuid);
        self::assertSame(456, $event->projectId);
        self::assertSame(789, $event->accessTokenId);
        self::assertSame('test@example.com', $event->accessTokenName);
        self::assertSame(741, $event->objectId);
        self::assertSame('devBranch', $event->objectType);
        self::assertSame('testName', $event->objectName);
        self::assertSame('testMessage', $event->message);
        self::assertSame(['testParam' => 'testValue'], $event->params);
        self::assertNull($event->actor);
    }

    public function testCreateFromArrayWithoutTokenIdWithActor(): void
    {
        $event = DevBranchDeletedEvent::fromArray(self::EVENT_MESSAGE_DATA_ACTOR_NO_TOKEN['data']);

        self::assertSame('01958fcb-6cf6-778b-ac16-fb7cd4f9ab3d', $event->uuid);
        self::assertSame(456, $event->projectId);
        self::assertNull($event->accessTokenId);
        self::assertNull($event->accessTokenName);
        self::assertSame(741, $event->objectId);
        self::assertSame('devBranch', $event->objectType);
        self::assertSame('testName', $event->objectName);
        self::assertSame('testMessage', $event->message);
        self::assertSame(['testParam' => 'testValue'], $event->params);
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
            'Keboola\MessengerBundle\ConnectionEvent\ApplicationEvent\Storage\DevBranchDeletedEvent expects event ' .
            'name "storage.devBranchDeleted" but is "foo"',
        );

        DevBranchDeletedEvent::fromArray([
            'name' => 'foo',
        ]);
    }

    public function testToArray(): void
    {
        $event = new DevBranchDeletedEvent(
            uuid: '01958fcb-6cf6-778b-ac16-fb7cd4f9ab3d',
            projectId: 456,
            accessTokenId: 789,
            accessTokenName: 'test@example.com',
            objectId: 741,
            objectType: 'devBranch',
            objectName: 'testName',
            message: 'testMessage',
            params: ['testParam' => 'testValue'],
        );

        self::assertSame([
            'name' => 'storage.devBranchDeleted',
            'uuid' => '01958fcb-6cf6-778b-ac16-fb7cd4f9ab3d',
            'idProject' => 456,
            'idAccessToken' => 789,
            'accessTokenName' => 'test@example.com',
            'objectId' => 741,
            'objectType' => 'devBranch',
            'objectName' => 'testName',
            'message' => 'testMessage',
            'params' => ['testParam' => 'testValue'],
            'actor' => null,
        ], $event->toArray());
    }
}
