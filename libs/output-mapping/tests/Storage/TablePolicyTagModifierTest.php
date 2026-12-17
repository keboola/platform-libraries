<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\Storage;

use Generator;
use GuzzleHttp\Exception\ConnectException;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\Psr7\Request;
use Keboola\OutputMapping\Exception\InvalidOutputException;
use Keboola\OutputMapping\Storage\LimitedRetryClientProvider;
use Keboola\OutputMapping\Storage\TableInfo;
use Keboola\OutputMapping\Storage\TablePolicyTagModifier;
use Keboola\StorageApi\Client;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApiBranch\ClientWrapper;
use Monolog\Handler\TestHandler;
use Monolog\Logger;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class TablePolicyTagModifierTest extends TestCase
{
    private const TABLE_ID = 'out.c-main.customers';
    private const TAG_A = 'projects/test-project/locations/eu/taxonomies/1/policyTags/11';
    private const TAG_B = 'projects/test-project/locations/eu/taxonomies/1/policyTags/12';
    private const JOB_ID = 123;
    private const REPLACED_WARNING = 'Replaced the policy tag of column "email" of table "out.c-main.customers": "' .
        self::TAG_B . '" is now "' . self::TAG_A . '".';
    private const TAG_CHANGED_JOB = [
        'status' => 'error',
        'error' => ['code' => 'storage.policyTags.currentTagChanged', 'message' => 'The policy tag changed.'],
    ];

    private TestHandler $logs;

    protected function setUp(): void
    {
        parent::setUp();
        $this->logs = new TestHandler();
    }

    public function testAllConfiguredTagsAreSentInOneRequest(): void
    {
        $updateClient = $this->createMock(Client::class);
        $updateClient->expects(self::once())
            ->method('apiPutJson')
            ->with(
                'tables/out.c-main.customers/definition',
                [
                    'columns' => [
                        // sent although the table detail has the same tag: Storage does the comparison
                        ['name' => 'email', 'policyTag' => self::TAG_A],
                        // sent with the name of the table column, matched case-insensitively
                        ['name' => 'Phone', 'policyTag' => self::TAG_A],
                    ],
                ],
                false,
            )
            ->willReturn($this->createJob([]));

        $this->createModifier($updateClient, $this->createWaitingClient(['status' => 'success']))->updatePolicyTags(
            // "note" is not in the map, so nothing names it: a tag is never removed
            $this->createTableInfo(['email' => self::TAG_A, 'Phone' => null, 'note' => self::TAG_B]),
            ['email' => self::TAG_A, 'phone' => self::TAG_A],
        );
    }

    public function testJobWhichChangesNothingIsAwaitedAndNotLogged(): void
    {
        $this->createModifier(
            $this->createUpdateClient($this->createJob([])),
            $this->createWaitingClient(['status' => 'success']),
        )->updatePolicyTags($this->createTableInfo(['email' => self::TAG_A]), ['email' => self::TAG_A]);

        self::assertSame([], $this->logs->getRecords());
    }

    /**
     * @dataProvider provideRecordedTags
     */
    public function testReplacedTagIsNamedByTheJob(?string $recordedTag): void
    {
        $this->createModifier(
            $this->createUpdateClient($this->createJob([$this->createChangedColumn(self::TAG_B)])),
            $this->createWaitingClient(['status' => 'success']),
        )->updatePolicyTags($this->createTableInfo(['email' => $recordedTag]), ['email' => self::TAG_A]);

        self::assertTrue($this->logs->hasWarning(self::REPLACED_WARNING));
    }

    public function provideRecordedTags(): Generator
    {
        yield 'recorded tag equals the configured one' => [self::TAG_A];
        yield 'no recorded tag' => [null];
        yield 'recorded tag equals the replaced one' => [self::TAG_B];
    }

    /**
     * @dataProvider provideColumnsWithoutReplacedTag
     */
    public function testSettingATagOfAnUntaggedColumnIsNoWarning(array $column): void
    {
        $this->createModifier(
            $this->createUpdateClient($this->createJob([$column])),
            $this->createWaitingClient(['status' => 'success']),
        )->updatePolicyTags($this->createTableInfo(['email' => null]), ['email' => self::TAG_A]);

        self::assertFalse($this->logs->hasWarningRecords());
        self::assertTrue($this->logs->hasInfo(
            'Policy tags of column(s) "email" of table "out.c-main.customers" were set.',
        ));
    }

    public function provideColumnsWithoutReplacedTag(): Generator
    {
        yield 'null' => [['name' => 'email', 'policyTagSet' => true, 'policyTagPrevious' => null]];
        yield 'missing' => [['name' => 'email', 'policyTagSet' => true]];
        yield 'same tag, other project form' => [[
            'name' => 'email',
            'policyTagSet' => true,
            'policyTagPrevious' => 'projects/1234/locations/eu/taxonomies/1/policyTags/11',
        ]];
    }

    /**
     * The job is waited for and the log falls back to the table detail.
     *
     * @dataProvider provideUnexpectedJobs
     */
    public function testJobOfAnUnexpectedShapeIsAwaited(array $job): void
    {
        $this->createModifier(
            $this->createUpdateClient($job),
            $this->createWaitingClient(['status' => 'success']),
        )->updatePolicyTags(
            $this->createTableInfo(['email' => self::TAG_B, 'phone' => self::TAG_A]),
            ['email' => self::TAG_A, 'phone' => self::TAG_A],
        );

        self::assertTrue($this->logs->hasWarning(self::REPLACED_WARNING));
        // "phone" has the configured tag already
        self::assertTrue($this->logs->hasInfo(
            'Policy tags of column(s) "email" of table "out.c-main.customers" were set.',
        ));
    }

    public function provideUnexpectedJobs(): Generator
    {
        yield 'no parameters' => [['id' => self::JOB_ID]];
        yield 'no columns' => [['id' => self::JOB_ID, 'operationParams' => []]];
        yield 'columns are not a list of columns' => [
            ['id' => self::JOB_ID, 'operationParams' => ['columns' => ['email']]],
        ];
        yield 'previous tag is not a string' => [[
            'id' => self::JOB_ID,
            'operationParams' => [
                'columns' => [['name' => 'email', 'policyTagSet' => true, 'policyTagPrevious' => ['tag']]],
            ],
        ]];
    }

    public function testAnswerWithoutAJobIsApplicationError(): void
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::never())->method('waitForJob');

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Storage did not return a job for the update of policy tags.');

        $this->createModifier($this->createUpdateClient(['id' => self::TABLE_ID]), $client, waits: 0)->updatePolicyTags(
            $this->createTableInfo(['email' => null]),
            ['email' => self::TAG_A],
        );
    }

    public function testColumnNotInTheTableIsUserError(): void
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::never())->method('apiPutJson');

        $this->expectException(InvalidOutputException::class);
        $this->expectExceptionMessage(
            'Table "out.c-main.customers": column(s) "emial" in "policy_tags" are not in the table. Declare them ' .
            'in "schema" or "columns" to add them with their policy tag.',
        );

        $this->createModifier($client, $client, requests: 0, waits: 0)->updatePolicyTags(
            $this->createTableInfo(['email' => null]),
            ['emial' => self::TAG_A, 'email' => self::TAG_A],
        );
    }

    public function testEmptyMapCreatesNoClient(): void
    {
        $provider = $this->createMock(LimitedRetryClientProvider::class);
        $provider->expects(self::never())->method('getClient');
        $clientWrapper = $this->createMock(ClientWrapper::class);
        $clientWrapper->expects(self::never())->method(self::anything());

        (new TablePolicyTagModifier($clientWrapper, new NullLogger(), $provider))
            ->updatePolicyTags($this->createTableInfo(['email' => null]), []);
    }

    /**
     * @dataProvider provideServerFailures
     */
    public function testServerFailureDoesNotStopALoadWhoseRecordedTagsMatch(
        ClientException|ConnectException $failure,
    ): void {
        $updateClient = $this->createMock(Client::class);
        $updateClient->expects(self::once())->method('apiPutJson')->willThrowException($failure);

        $this->createModifier($updateClient, $this->createMock(Client::class), waits: 0)->updatePolicyTags(
            // the same tag, recorded in the other project form
            $this->createTableInfo(['email' => 'projects/1234/locations/eu/taxonomies/1/policyTags/11']),
            ['email' => self::TAG_A],
        );

        self::assertTrue($this->logs->hasWarning(
            'The current policy tags of table "out.c-main.customers" could not be checked: No answer. The load ' .
            'continues with the policy tags Storage last recorded, which match the configuration.',
        ));
    }

    /**
     * @dataProvider provideServerFailures
     */
    public function testServerFailureStopsALoadWhoseRecordedTagsDoNotMatch(
        ClientException|ConnectException $failure,
    ): void {
        $updateClient = $this->createMock(Client::class);
        $updateClient->expects(self::once())->method('apiPutJson')->willThrowException($failure);

        $this->expectExceptionObject($failure);

        // "email" matches, "phone" has no recorded tag
        $this->createModifier($updateClient, $this->createMock(Client::class), waits: 0)->updatePolicyTags(
            $this->createTableInfo(['email' => self::TAG_A, 'phone' => null]),
            ['email' => self::TAG_A, 'phone' => self::TAG_A],
        );
    }

    public function provideServerFailures(): Generator
    {
        yield 'current tags not read' => [
            new ClientException('No answer.', 502, null, 'storage.policyTags.currentTagsNotVerified'),
        ];
        yield 'server error' => [new ClientException('No answer.', 500)];
        yield 'maintenance' => [new ClientException('No answer', 503)];
        // thrown by the Storage client as it is, see testConnectionErrorComesFromTheStorageClientAsItIs()
        yield 'no connection or timeout' => [new ConnectException('No answer.', new Request('PUT', '/'))];
        yield 'connection broken during the answer' => [new ClientException('No answer.', 0)];
    }

    /**
     * The other tests mock the Storage client. This one pins which exception the real client throws.
     */
    public function testConnectionErrorComesFromTheStorageClientAsItIs(): void
    {
        $request = new Request('PUT', '/');
        $handler = new MockHandler([
            new ConnectException('No answer.', $request),
            new ConnectException('No answer.', $request),
        ]);
        $client = new Client([
            'url' => 'https://storage.example.com',
            'token' => 'dummy-token',
            'backoffMaxTries' => 1,
            'handler' => $handler,
        ]);

        $provider = $this->createMock(LimitedRetryClientProvider::class);
        $provider->expects(self::once())->method('getClient')->willReturn($client);
        $clientWrapper = $this->createMock(ClientWrapper::class);
        $clientWrapper->expects(self::never())->method('getTableAndFileStorageClient');

        (new TablePolicyTagModifier($clientWrapper, new Logger('test', [$this->logs]), $provider))
            ->updatePolicyTags($this->createTableInfo(['email' => self::TAG_A]), ['email' => self::TAG_A]);

        self::assertTrue($this->logs->hasWarningThatContains('could not be checked: No answer.'));
        // the client retries it like a server error
        self::assertCount(0, $handler);
    }

    public function testTagWhichCouldNotBeVerifiedStopsTheLoad(): void
    {
        $updateClient = $this->createMock(Client::class);
        // Storage verifies a tag only when it differs from the current one
        $updateClient->expects(self::once())->method('apiPutJson')->willThrowException(
            new ClientException('No answer.', 502, null, 'storage.policyTags.existenceNotVerified'),
        );

        $this->expectException(ClientException::class);
        $this->expectExceptionCode(502);

        $this->createModifier($updateClient, $this->createMock(Client::class), waits: 0)->updatePolicyTags(
            $this->createTableInfo(['email' => self::TAG_A]),
            ['email' => self::TAG_A],
        );
    }

    /**
     * @dataProvider provideRecordedTags
     */
    public function testStorageRefusalIsUserError(?string $recordedTag): void
    {
        $updateClient = $this->createMock(Client::class);
        $updateClient->expects(self::once())->method('apiPutJson')->willThrowException(
            new ClientException('The project cannot read data protected by the policy tag.', 400),
        );

        try {
            $this->createModifier($updateClient, $this->createMock(Client::class), waits: 0)->updatePolicyTags(
                $this->createTableInfo(['email' => $recordedTag]),
                ['email' => self::TAG_A],
            );
            self::fail('A refused tag must fail the output mapping.');
        } catch (InvalidOutputException $e) {
            self::assertSame(
                'Cannot set policy tags of table "out.c-main.customers": ' .
                'The project cannot read data protected by the policy tag.',
                $e->getMessage(),
            );
            self::assertSame(400, $e->getCode());
        }
    }

    public function testFailedStorageJobIsUserError(): void
    {
        $this->expectException(InvalidOutputException::class);
        $this->expectExceptionMessage(
            'Cannot set policy tags of table "out.c-main.customers": Applying the policy tags failed.',
        );

        $this->createModifier(
            $this->createUpdateClient($this->createJob([$this->createChangedColumn(null)])),
            $this->createWaitingClient([
                'status' => 'error',
                'error' => [
                    'code' => 'storage.policyTags.assignmentFailed',
                    'message' => 'Applying the policy tags failed.',
                ],
            ]),
        )->updatePolicyTags($this->createTableInfo(['email' => null]), ['email' => self::TAG_A]);
    }

    public function testUpdateIsSentAgainWhenTheTagChangedMeanwhile(): void
    {
        $updateClient = $this->createMock(Client::class);
        $updateClient->expects(self::exactly(2))->method('apiPutJson')->willReturnOnConsecutiveCalls(
            $this->createJob([$this->createChangedColumn(null)]),
            $this->createJob([$this->createChangedColumn(self::TAG_B)]),
        );
        $client = $this->createMock(Client::class);
        $client->expects(self::exactly(2))->method('waitForJob')->willReturnOnConsecutiveCalls(
            self::TAG_CHANGED_JOB,
            ['status' => 'success'],
        );

        $this->createModifier($updateClient, $client, requests: 2, waits: 2)
            ->updatePolicyTags($this->createTableInfo(['email' => null]), ['email' => self::TAG_A]);

        // named by the second answer
        self::assertTrue($this->logs->hasWarning(self::REPLACED_WARNING));
    }

    public function testUpdateIsSentAgainOnlyOnce(): void
    {
        $updateClient = $this->createMock(Client::class);
        $updateClient->expects(self::exactly(2))->method('apiPutJson')
            ->willReturn($this->createJob([$this->createChangedColumn(self::TAG_B)]));
        $client = $this->createMock(Client::class);
        $client->expects(self::exactly(2))->method('waitForJob')->willReturn(self::TAG_CHANGED_JOB);

        $this->expectException(InvalidOutputException::class);
        $this->expectExceptionMessage('The policy tag changed.');

        $this->createModifier($updateClient, $client, requests: 2, waits: 2)
            ->updatePolicyTags($this->createTableInfo(['email' => null]), ['email' => self::TAG_A]);
    }

    private function createModifier(
        Client&MockObject $updateClient,
        Client&MockObject $client,
        int $requests = 1,
        int $waits = 1,
    ): TablePolicyTagModifier {
        $provider = $this->createMock(LimitedRetryClientProvider::class);
        $provider->expects(self::exactly($requests))->method('getClient')->willReturn($updateClient);
        $clientWrapper = $this->createMock(ClientWrapper::class);
        $clientWrapper->expects(self::exactly($waits))->method('getTableAndFileStorageClient')->willReturn($client);

        return new TablePolicyTagModifier($clientWrapper, new Logger('test', [$this->logs]), $provider);
    }

    private function createUpdateClient(array $job): Client&MockObject
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::once())->method('apiPutJson')->willReturn($job);
        return $client;
    }

    private function createWaitingClient(array $finishedJob): Client&MockObject
    {
        $client = $this->createMock(Client::class);
        $client->expects(self::once())->method('waitForJob')->with(self::JOB_ID)->willReturn($finishedJob);
        return $client;
    }

    private function createJob(array $columns): array
    {
        return [
            'id' => self::JOB_ID,
            'status' => 'waiting',
            'operationName' => 'tableDefinitionUpdate',
            'operationParams' => ['columns' => $columns],
        ];
    }

    private function createChangedColumn(?string $previousTag): array
    {
        return [
            'name' => 'email',
            'policyTag' => self::TAG_A,
            'policyTagSet' => true,
            'policyTagPrevious' => $previousTag,
        ];
    }

    /**
     * @param array<string, string|null> $columnTags tag of each column of the table, null for none
     */
    private function createTableInfo(array $columnTags): TableInfo
    {
        $definitionColumns = [];
        foreach ($columnTags as $name => $policyTag) {
            $definition = ['type' => 'STRING', 'nullable' => true];
            if ($policyTag !== null) {
                $definition['policyTag'] = $policyTag;
            }
            $definitionColumns[] = ['name' => $name, 'definition' => $definition];
        }

        return new TableInfo([
            'id' => self::TABLE_ID,
            'isTyped' => true,
            'primaryKey' => [],
            'columns' => array_keys($columnTags),
            'definition' => ['columns' => $definitionColumns],
        ]);
    }
}
