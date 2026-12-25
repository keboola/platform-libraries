<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Authz;

use Closure;
use Generator;
use InvalidArgumentException;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\Authz\AuthzDecision;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Authz\VariableOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\OAuth\CanStoreAuthorization;
use Keboola\PermissionChecker\Check\Vault\CanModifyVariable;
use Keboola\PermissionChecker\Exception\AuthzComparisonSkippedException;
use Keboola\PermissionChecker\Exception\AuthzSubjectInvalidException;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\PermissionChecker;
use Keboola\PermissionChecker\PermissionCheckInterface;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use LogicException;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;
use RuntimeException;
use Stringable;
use Throwable;

class PermissionCheckerAuthzTest extends TestCase
{
    /** @var list<array{message: string, context: array<mixed>}> */
    private array $records = [];

    /** @var list<array{checks: list<array<string, int|string|bool>>, compareOnly: bool}> */
    private array $calls = [];

    public static function provideEnforcedFeatures(): Generator
    {
        yield 'compatible' => [['authz-compatible']];
        yield 'fine grained' => [['authz-fine-grained']];
        yield 'legacy retired' => [['authz-legacy-retired']];
        yield 'two stages at once' => [['authz-shadow', 'authz-compatible']];
    }

    public function testLegacyProjectAsksNobody(): void
    {
        $checker = new PermissionChecker($this->client(static fn() => self::fail('Connection was asked')));

        $checker->checkPermissions($this->token([], 'admin'), $this->updateVariable());

        $this->expectException(PermissionDeniedException::class);
        $this->expectExceptionMessage('Role "readOnly" is not allowed to modify variable');
        $checker->checkPermissions($this->token([], 'readOnly'), $this->updateVariable());
    }

    public function testWithoutClientTheRuleDecidesInEveryStage(): void
    {
        $this->expectException(PermissionDeniedException::class);
        $this->expectExceptionMessage('Role "none" is not allowed to modify variable');

        (new PermissionChecker())->checkPermissions($this->token(['authz-compatible']), $this->updateVariable());
    }

    /**
     * @param list<string> $features
     * @dataProvider provideEnforcedFeatures
     */
    public function testAllowOfConnectionBeatsTheRule(array $features): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)));

        // a person with custom roles only has no role, which the rule refuses
        $checker->checkPermissions($this->token($features), $this->updateVariable());

        self::assertSame(
            [['checks' => [['action' => 'vault:variable:update', 'branchId' => 456]], 'compareOnly' => false]],
            $this->calls,
        );
    }

    /**
     * @param list<string> $features
     * @dataProvider provideEnforcedFeatures
     */
    public function testDenyOfConnectionBeatsTheRule(array $features): void
    {
        $checker = new PermissionChecker($this->client($this->answer(false)));

        try {
            $checker->checkPermissions($this->token($features, 'admin'), $this->updateVariable());
            self::fail('The action was allowed');
        } catch (PermissionDeniedException $e) {
            self::assertSame('You are not allowed to perform the action "vault:variable:update"', $e->getMessage());
            self::assertSame(403, $e->getCode());
            self::assertSame(PermissionDeniedException::REASON_DENIED_BY_AUTHORIZATION, $e->getReason());
        }
    }

    public static function provideFailures(): Generator
    {
        yield 'no answer' => [new AuthzUnavailableException(), 503];
        yield 'invalid credential' => [new AuthzSubjectInvalidException(), 401];
    }

    /**
     * @dataProvider provideFailures
     */
    public function testFailureNeverFallsBackToTheRule(Throwable $failure, int $code): void
    {
        $checker = new PermissionChecker($this->client(static fn() => throw $failure));

        try {
            $checker->checkPermissions($this->token(['authz-compatible'], 'admin'), $this->updateVariable());
            self::fail('The action was allowed');
        } catch (AuthzUnavailableException|AuthzSubjectInvalidException $e) {
            self::assertSame($failure, $e);
            self::assertSame($code, $e->getCode());
            self::assertNotInstanceOf(PermissionDeniedException::class, $e);
        }
    }

    public static function provideBrokenAnswers(): Generator
    {
        yield 'none' => [[]];
        yield 'one too many' => [[
            new AuthzDecision('vault:variable:update', true),
            new AuthzDecision('vault:variable:update', true),
        ]];
        yield 'another action' => [[new AuthzDecision('vault:variable:delete', true)]];
        yield 'not a list' => [[1 => new AuthzDecision('vault:variable:update', true)]];
    }

    /**
     * @param array<int, AuthzDecision> $answer
     * @dataProvider provideBrokenAnswers
     */
    public function testAnswerWhichDoesNotFitTheQuestionIsNoAnswer(array $answer): void
    {
        $checker = new PermissionChecker($this->client(static fn() => $answer));

        $this->expectException(AuthzUnavailableException::class);
        $checker->checkPermissions($this->token(['authz-compatible'], 'admin'), $this->updateVariable());
    }

    public function testAllChecksAreAskedAtOnceInListsOfHundred(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)));
        $checks = array_map(
            static fn(int $branch) => new CanModifyVariable(BranchType::DEV, VariableOperation::UPDATE, $branch),
            range(1, 101),
        );

        $checker->checkAllPermissions($this->token(['authz-compatible']), $checks);

        self::assertSame([100, 1], array_map(static fn(array $call) => count($call['checks']), $this->calls));
        self::assertSame(101, $this->calls[1]['checks'][0]['branchId']);
    }

    public function testOneDeniedCheckRefusesTheWholeList(): void
    {
        $checker = new PermissionChecker($this->client(static fn() => [
            new AuthzDecision('vault:variable:update', true),
            new AuthzDecision('vault:variable:delete', false, 'userRole'),
        ]));

        $this->expectException(PermissionDeniedException::class);
        $this->expectExceptionMessage('"vault:variable:delete"');
        $checker->checkAllPermissions($this->token(['authz-compatible'], 'admin'), [
            $this->updateVariable(),
            new CanModifyVariable(BranchType::DEFAULT, VariableOperation::DELETE, AuthzCheck::DEFAULT_BRANCH),
        ]);
    }

    public function testCheckConnectionCannotAnswerKeepsItsRule(): void
    {
        $checker = new PermissionChecker($this->client(static fn() => self::fail('Connection was asked')));
        $token = $this->token(['authz-compatible']);
        $rule = $this->createMock(PermissionCheckInterface::class);
        $rule->expects(self::once())->method('checkPermissions')
            ->willThrowException(new PermissionDeniedException('Refused by the rule'));

        $checker->checkPermissions($token, $this->createStub(PermissionCheckInterface::class));

        $this->expectExceptionMessage('Refused by the rule');
        $checker->checkPermissions($token, $rule);
    }

    public function testRuleOfAnotherCheckAppliesNextToTheAnswer(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)));
        $rule = $this->createMock(PermissionCheckInterface::class);
        $rule->expects(self::once())->method('checkPermissions')
            ->willThrowException(new PermissionDeniedException('Refused by the rule'));

        $this->expectExceptionMessage('Refused by the rule');
        $checker->checkAllPermissions($this->token(['authz-compatible']), [$this->updateVariable(), $rule]);
    }

    public function testShadowRecordsAnAllowTheRuleRefuses(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)), $this->logger());

        try {
            $checker->checkPermissions($this->token(['authz-shadow']), $this->updateVariable());
            self::fail('The rule was not applied');
        } catch (PermissionDeniedException $e) {
            self::assertSame('Role "none" is not allowed to modify variable', $e->getMessage());
        }

        self::assertTrue($this->calls[0]['compareOnly']);
        self::assertSame([[
            'message' => 'Authorization check differs from the permission rule',
            'context' => [
                'projectId' => '123',
                'checks' => [['action' => 'vault:variable:update', 'branchId' => 456]],
                'ruleAllowed' => false,
                'checkAllowed' => true,
                'deniedBy' => null,
            ],
        ]], $this->records);
    }

    public function testShadowRecordsADenyTheRuleAllows(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(false)), $this->logger());

        $checker->checkPermissions($this->token(['authz-shadow'], 'admin'), $this->updateVariable());

        self::assertCount(1, $this->records);
        self::assertTrue($this->records[0]['context']['ruleAllowed']);
        self::assertFalse($this->records[0]['context']['checkAllowed']);
        self::assertSame('userRole', $this->records[0]['context']['deniedBy']);
    }

    public function testShadowRecordsNothingWhenBothAgree(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)), $this->logger());

        $checker->checkPermissions($this->token(['authz-shadow'], 'admin'), $this->updateVariable());

        self::assertCount(1, $this->calls);
        self::assertSame([], $this->records);
    }

    public static function provideShadowErrors(): Generator
    {
        yield 'no answer' => [new AuthzUnavailableException(new LogicException('secret')), 503, LogicException::class];
        yield 'invalid credential' => [new AuthzSubjectInvalidException(), 401, null];
        yield 'a bug of the client' => [new RuntimeException('secret', 7), 7, null];
    }

    /**
     * @dataProvider provideShadowErrors
     */
    public function testShadowOnlyRecordsAnError(Throwable $error, int $code, ?string $previous): void
    {
        $checker = new PermissionChecker($this->client(static fn() => throw $error), $this->logger());

        $checker->checkAllPermissions(
            $this->token(['authz-shadow'], 'admin'),
            [$this->updateVariable(), $this->updateVariable()],
        );

        self::assertSame([[
            'message' => 'Authorization check for comparison failed',
            'context' => [
                'projectId' => '123',
                'actions' => ['vault:variable:update'],
                'error' => $error::class,
                'errorCode' => $code,
                'previousError' => $previous,
            ],
        ]], $this->records);
    }

    public function testCheckAfterOneKeptByItsRuleIsStillAsked(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)));

        $checker->checkAllPermissions(
            $this->token(['authz-compatible']),
            [$this->createStub(PermissionCheckInterface::class), $this->updateVariable()],
        );

        self::assertCount(1, $this->calls);
    }

    public function testShadowRecordsADifferenceAfterAnAgreement(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)), $this->logger());

        try {
            $checker->checkAllPermissions($this->token(['authz-shadow', 'protected-default-branch'], 'developer'), [
                $this->updateVariable(),
                new CanModifyVariable(BranchType::DEFAULT, VariableOperation::DELETE, AuthzCheck::DEFAULT_BRANCH),
            ]);
            self::fail('The rule was not applied');
        } catch (PermissionDeniedException) {
        }

        self::assertSame(
            [[['action' => 'vault:variable:delete', 'branchId' => 'default']]],
            array_column(array_column($this->records, 'context'), 'checks'),
        );
    }

    public static function provideTwoQuestionAnswers(): Generator
    {
        yield 'rule allows, both allowed' => ['admin', [true, true], null];
        yield 'rule allows, one denied' => ['admin', [true, false], [true, false]];
        yield 'rule refuses, one allowed' => ['readOnly', [true, false], null];
        yield 'rule refuses, both allowed' => ['readOnly', [true, true], [false, true]];
    }

    /**
     * @param array{bool, bool} $answers
     * @param array{bool, bool}|null $recorded the results of the rule and of Connection, when they differ
     * @dataProvider provideTwoQuestionAnswers
     */
    public function testShadowComparesARuleWithAllItsAnswers(string $role, array $answers, ?array $recorded): void
    {
        $checker = new PermissionChecker($this->client(static fn() => [
            new AuthzDecision('first', $answers[0], $answers[0] ? null : 'grants'),
            new AuthzDecision('second', $answers[1], $answers[1] ? null : 'userRole'),
        ]), $this->logger());

        try {
            $checker->checkPermissions($this->token(['authz-shadow'], $role), $this->twoQuestions());
        } catch (PermissionDeniedException) {
        }

        self::assertSame(
            $recorded === null ? [] : [[$recorded[0], $recorded[1], $answers[1] ? null : 'userRole']],
            array_map(static fn(array $record) => [
                $record['context']['ruleAllowed'],
                $record['context']['checkAllowed'],
                $record['context']['deniedBy'],
            ], $this->records),
        );
    }

    public function testShadowComparesEveryRuleWithItsOwnAnswers(): void
    {
        $checker = new PermissionChecker($this->client(static fn() => [
            new AuthzDecision('first', true),
            new AuthzDecision('second', true),
            new AuthzDecision('vault:variable:update', true),
            new AuthzDecision('vault:variable:delete', false, 'userRole'),
        ]), $this->logger());

        $checker->checkAllPermissions($this->token(['authz-shadow'], 'admin'), [
            $this->twoQuestions(),
            $this->updateVariable(),
            new CanModifyVariable(BranchType::DEV, VariableOperation::DELETE, 456),
        ]);

        self::assertSame(
            [[['action' => 'vault:variable:delete', 'branchId' => 456]]],
            array_column(array_column($this->records, 'context'), 'checks'),
        );
    }

    public static function provideBranches(): Generator
    {
        yield 'an id' => [456, 456];
        yield 'an id as a string' => ['456', 456];
        yield 'the default branch' => ['default', 'default'];
    }

    /**
     * @dataProvider provideBranches
     */
    public function testBranchIsSentAsANumberOrAsTheDefaultOne(int|string $given, int|string $sent): void
    {
        $check = new CanModifyVariable(BranchType::DEV, VariableOperation::CREATE, $given);

        self::assertSame($sent, $check->getAuthzChecks()[0]->branchId);
    }

    public static function provideBrokenBranches(): Generator
    {
        yield 'empty' => [''];
        yield 'a name' => ['main'];
        yield 'negative' => ['-1'];
        yield 'a number with a space' => ['456 '];
    }

    /**
     * @dataProvider provideBrokenBranches
     */
    public function testAnythingElseIsNoBranch(string $branchId): void
    {
        $this->expectException(InvalidArgumentException::class);
        (new CanModifyVariable(BranchType::DEV, VariableOperation::CREATE, $branchId))->getAuthzChecks();
    }

    public function testShadowErrorNamesEveryActionOnce(): void
    {
        $checker = new PermissionChecker(
            $this->client(static fn() => throw new AuthzUnavailableException()),
            $this->logger(),
        );

        $checker->checkAllPermissions($this->token(['authz-shadow'], 'admin'), [
            $this->updateVariable(),
            $this->updateVariable(),
            new CanModifyVariable(BranchType::DEV, VariableOperation::DELETE, 456),
        ]);

        self::assertSame(['vault:variable:update', 'vault:variable:delete'], $this->records[0]['context']['actions']);
    }

    public function testShadowRefusalComesFromTheRuleOfTheRefusedCheck(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)));

        $this->expectExceptionMessage('Role "developer" is not allowed to modify variables on default branch');
        $checker->checkAllPermissions($this->token(['authz-shadow', 'protected-default-branch'], 'developer'), [
            $this->updateVariable(),
            new CanModifyVariable(BranchType::DEFAULT, VariableOperation::UPDATE, AuthzCheck::DEFAULT_BRANCH),
        ]);
    }

    public function testVariableCheckNeedsBothTheOperationAndTheBranch(): void
    {
        self::assertSame([], (new CanModifyVariable(BranchType::DEV))->getAuthzChecks());

        $this->expectException(LogicException::class);
        new CanModifyVariable(BranchType::DEV, VariableOperation::CREATE);
    }

    public function testVariableCheckRefusesABranchWithoutAnOperation(): void
    {
        $this->expectException(LogicException::class);
        new CanModifyVariable(BranchType::DEV, branchId: 1);
    }

    public function testCheckCarriesOnlyTheFieldsOfItsObject(): void
    {
        self::assertSame(['action' => 'queue:job:list'], (new AuthzCheck('queue:job:list'))->toArray());
        self::assertSame(
            ['action' => 'queue:job:run', 'branchId' => 'default', 'componentId' => 'keboola.component'],
            (new AuthzCheck('queue:job:run', AuthzCheck::DEFAULT_BRANCH, 'keboola.component'))->toArray(),
        );
    }

    public static function provideShadowAnswersForAThrowingLogger(): Generator
    {
        yield 'a difference' => [static fn(array $checks) => array_map(
            static fn(AuthzCheck $check) => new AuthzDecision($check->action, $check->branchId === 456, null),
            $checks,
        )];
        yield 'a failed call' => [static fn() => throw new AuthzUnavailableException()];
    }

    /**
     * @dataProvider provideShadowAnswersForAThrowingLogger
     */
    public function testShadowIsNotChangedByAThrowingLogger(callable $answer): void
    {
        $checker = new PermissionChecker($this->client($answer), $this->throwingLogger());
        $update = new CanModifyVariable(BranchType::DEV, VariableOperation::UPDATE, 1);

        $checker->checkPermissions($this->token(['authz-shadow'], 'admin'), $update);

        $this->expectException(PermissionDeniedException::class);
        $checker->checkPermissions($this->token(['authz-shadow'], 'readOnly'), $this->updateVariable());
    }

    public function testShadowKeepsTheRuleWhenTheQuestionCannotBeBuilt(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)), $this->logger());
        $broken = new CanModifyVariable(BranchType::DEV, VariableOperation::UPDATE, 'main');

        $checker->checkPermissions($this->token(['authz-shadow'], 'admin'), $broken);

        self::assertSame([], $this->calls);
        self::assertSame([[
            'message' => 'Authorization check for comparison failed',
            'context' => [
                'projectId' => '123',
                'check' => CanModifyVariable::class,
                'error' => InvalidArgumentException::class,
                'errorCode' => 0,
                'previousError' => null,
            ],
        ]], $this->records);

        $this->expectException(PermissionDeniedException::class);
        $this->expectExceptionMessage('Role "readOnly" is not allowed to modify variable');
        $checker->checkPermissions($this->token(['authz-shadow'], 'readOnly'), $broken);
    }

    public function testShadowRefusesByTheFirstRuleInOrder(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)));

        $this->expectExceptionMessage('Role "developer" is not allowed to modify variables on default branch');
        $checker->checkAllPermissions($this->token(['authz-shadow', 'protected-default-branch'], 'developer'), [
            new CanModifyVariable(BranchType::DEFAULT, VariableOperation::UPDATE, AuthzCheck::DEFAULT_BRANCH),
            new CanModifyVariable(null),
        ]);
    }

    public function testShadowKeepsARefusalWhenALaterRuleFails(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)));
        $token = $this->token(['authz-shadow'], 'readOnly');
        $failing = $this->createMock(PermissionCheckInterface::class);
        $failing->method('checkPermissions')->willThrowException(new LogicException('broken rule'));

        try {
            $checker->checkAllPermissions($token, [$this->updateVariable(), $failing]);
            self::fail('The action was allowed');
        } catch (PermissionDeniedException $e) {
            self::assertSame('Role "readOnly" is not allowed to modify variable', $e->getMessage());
        }

        // with no refusal before it the error is the result, as in every stage
        $this->expectException(LogicException::class);
        $checker->checkAllPermissions($token, [$failing, $this->updateVariable()]);
    }

    public function testShadowDoesNotRecordASkippedComparison(): void
    {
        $checker = new PermissionChecker(
            $this->client(static fn() => throw new AuthzComparisonSkippedException()),
            $this->logger(),
        );

        $checker->checkPermissions($this->token(['authz-shadow'], 'admin'), $this->updateVariable());

        self::assertCount(1, $this->calls);
        self::assertSame([], $this->records);
    }

    public static function provideStagesDecidedByConnection(): Generator
    {
        yield 'compatible' => [['authz-compatible']];
        yield 'fine-grained' => [['authz-fine-grained']];
        yield 'legacy retired' => [['authz-legacy-retired']];
    }

    /**
     * The rule of the check lets every identity, so only the answer can refuse.
     *
     * @param list<string> $features
     * @dataProvider provideStagesDecidedByConnection
     */
    public function testCredentialStorageIsDecidedByConnectionPastTheLegacyStage(array $features): void
    {
        $asked = [];
        $checker = new PermissionChecker($this->client(function (array $checks) use (&$asked): array {
            /** @var list<AuthzCheck> $checks */
            $asked[] = array_map(static fn(AuthzCheck $check) => $check->toArray(), $checks);

            return array_map(static fn(AuthzCheck $check) => new AuthzDecision($check->action, false), $checks);
        }));

        try {
            $checker->checkPermissions(
                $this->token($features, 'readOnly'),
                new CanStoreAuthorization('keboola.component', '456'),
            );
            self::fail('A refusal of Connection must be passed on.');
        } catch (PermissionDeniedException $e) {
            self::assertSame(PermissionDeniedException::REASON_DENIED_BY_AUTHORIZATION, $e->getReason());
        }

        self::assertSame(
            [[['action' => 'oauth:credential:create', 'branchId' => 456, 'componentId' => 'keboola.component']]],
            $asked,
        );
    }

    public static function provideUnaskedChecks(): Generator
    {
        foreach (['authz-compatible', 'authz-fine-grained', 'authz-legacy-retired'] as $feature) {
            yield $feature => [$feature];
        }
    }

    /**
     * @dataProvider provideUnaskedChecks
     */
    public function testCheckWithoutItsQuestionIsRefusedWhereTheAnswerDecides(string $feature): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)), $this->logger());
        // the rule of each of these checks allows an admin
        $token = $this->token([$feature], 'admin');

        foreach ([1, 2] as $ignored) {
            try {
                $checker->checkAllPermissions(
                    $token,
                    [$this->updateVariable(), new CanModifyVariable(BranchType::DEV)],
                );
                self::fail('There is no answer');
            } catch (AuthzUnavailableException $e) {
                self::assertSame(503, $e->getCode());
            }
        }

        self::assertSame([], $this->calls);
        $record = [
            'message' => 'Permission check cannot be asked of Connection',
            'context' => ['projectId' => '123', 'check' => CanModifyVariable::class],
        ];
        self::assertSame([$record, $record], $this->records);
    }

    public function testRefusalOfAnUnaskedCheckSurvivesAThrowingLogger(): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)), $this->throwingLogger());

        $this->expectException(AuthzUnavailableException::class);
        $checker->checkPermissions($this->token(['authz-compatible'], 'admin'), new CanModifyVariable(BranchType::DEV));
    }

    public static function provideAnswersAboutTheQuestion(): Generator
    {
        yield 'names nothing' => [456, 'keboola.component', null, null];
        yield 'the same branch and component' => [456, 'keboola.component', 456, 'keboola.component'];
        yield 'the same branch as digits' => [456, null, '456', null];
        yield 'the default branch' => ['default', null, 'default', null];
        yield 'the default branch by its id' => ['default', null, 123, null];
        yield 'the default branch by its id as digits' => ['default', null, '123', null];
        yield 'the id of what turns out to be the default branch' => [456, null, 'default', null];
    }

    /**
     * @dataProvider provideAnswersAboutTheQuestion
     */
    public function testAnswerWhichNamesWhatWasAskedIsTaken(
        int|string $askedBranch,
        ?string $askedComponent,
        int|string|null $branch,
        ?string $component,
    ): void {
        $checker = new PermissionChecker($this->client(
            static fn() => [new AuthzDecision('first', true, null, $branch, $component)],
        ));

        $checker->checkPermissions(
            $this->token(['authz-compatible'], 'admin'),
            $this->oneQuestion(new AuthzCheck('first', $askedBranch, $askedComponent)),
        );

        self::assertCount(1, $this->calls);
    }

    public static function provideAnswersAboutSomethingElse(): Generator
    {
        yield 'another branch' => [456, null, 457, null];
        yield 'another branch as digits' => [456, null, '457', null];
        yield 'no branch was asked' => [null, null, 456, null];
        yield 'no branch was asked, the default one answered' => [null, null, 'default', null];
        yield 'no branch at all' => [456, null, 'main', null];
        yield 'no branch at all for the default one' => ['default', null, 'main', null];
        yield 'another component' => [456, 'keboola.component', null, 'keboola.other'];
        yield 'no component was asked' => [456, null, null, 'keboola.component'];
    }

    /**
     * @dataProvider provideAnswersAboutSomethingElse
     */
    public function testAnswerAboutSomethingElseIsNoAnswer(
        int|string|null $askedBranch,
        ?string $askedComponent,
        int|string|null $branch,
        ?string $component,
    ): void {
        $checker = new PermissionChecker($this->client(
            static fn() => [new AuthzDecision('first', true, null, $branch, $component)],
        ));

        $this->expectException(AuthzUnavailableException::class);
        $checker->checkPermissions(
            $this->token(['authz-compatible'], 'admin'),
            $this->oneQuestion(new AuthzCheck('first', $askedBranch, $askedComponent)),
        );
    }

    public static function provideStagesDecidedByTheRule(): Generator
    {
        yield 'legacy' => [[]];
        yield 'shadow' => [['authz-shadow']];
    }

    /**
     * @param list<string> $features
     * @dataProvider provideStagesDecidedByTheRule
     */
    public function testRuleDecidingWhereItShouldIsNotRecorded(array $features): void
    {
        $checker = new PermissionChecker($this->client($this->answer(true)), $this->logger());

        $checker->checkAllPermissions(
            $this->token($features, 'admin'),
            [new CanModifyVariable(BranchType::DEV), $this->createStub(PermissionCheckInterface::class)],
        );

        self::assertSame([], $this->records);
    }

    public function testDenyInTheSecondListRefuses(): void
    {
        $checker = new PermissionChecker($this->client(fn(array $checks) => array_map(
            static fn(AuthzCheck $check) => new AuthzDecision($check->action, $check->branchId !== 101, 'userRole'),
            $checks,
        )));

        $this->expectException(PermissionDeniedException::class);
        $checker->checkAllPermissions($this->token(['authz-compatible']), $this->updatesOfBranches(101));
    }

    public function testFailureOfTheSecondListIsNoAnswer(): void
    {
        $checker = new PermissionChecker($this->client(fn(array $checks) => count($checks) === 1
            ? throw new AuthzUnavailableException()
            : ($this->answer(true))($checks)));

        $this->expectException(AuthzUnavailableException::class);
        $checker->checkAllPermissions($this->token(['authz-compatible'], 'admin'), $this->updatesOfBranches(101));
    }

    /**
     * @return list<CanModifyVariable>
     */
    private function updatesOfBranches(int $count): array
    {
        return array_map(
            static fn(int $branch) => new CanModifyVariable(BranchType::DEV, VariableOperation::UPDATE, $branch),
            range(1, $count),
        );
    }

    private function throwingLogger(): AbstractLogger
    {
        return new class extends AbstractLogger {
            public function log($level, string|Stringable $message, array $context = []): void
            {
                throw new RuntimeException('The log cannot be written');
            }
        };
    }

    private function oneQuestion(AuthzCheck $check): ServiceActionCheckInterface
    {
        return new class ($check) implements ServiceActionCheckInterface {
            public function __construct(private readonly AuthzCheck $check)
            {
            }

            public function getAuthzChecks(): array
            {
                return [$this->check];
            }

            public function checkPermissions(StorageApiToken $token): void
            {
            }
        };
    }

    /**
     * A check which asks two questions and whose rule refuses a read-only token.
     */
    private function twoQuestions(): ServiceActionCheckInterface
    {
        return new class implements ServiceActionCheckInterface {
            public function getAuthzChecks(): array
            {
                return [new AuthzCheck('first'), new AuthzCheck('second')];
            }

            public function checkPermissions(StorageApiToken $token): void
            {
                if ($token->isRole(Role::READ_ONLY)) {
                    throw new PermissionDeniedException('Read only');
                }
            }
        };
    }

    private function updateVariable(): CanModifyVariable
    {
        return new CanModifyVariable(BranchType::DEV, VariableOperation::UPDATE, 456);
    }

    private function answer(bool $allowed): callable
    {
        return static fn(array $checks) => array_map(
            static fn(AuthzCheck $check) => new AuthzDecision($check->action, $allowed, $allowed ? null : 'userRole'),
            $checks,
        );
    }

    private function client(callable $answer): AuthzClientInterface
    {
        $client = $this->createMock(AuthzClientInterface::class);
        $client->method('check')->willReturnCallback(
            function (BaseStorageApiToken $token, array $checks, bool $compareOnly) use ($answer) {
                $this->calls[] = [
                    'checks' => array_map(static fn(AuthzCheck $check) => $check->toArray(), $checks),
                    'compareOnly' => $compareOnly,
                ];

                return $answer($checks);
            },
        );

        return $client;
    }

    private function logger(): AbstractLogger
    {
        $record = function (string $message, array $context): void {
            $this->records[] = ['message' => $message, 'context' => $context];
        };

        return new class ($record) extends AbstractLogger {
            public function __construct(private readonly Closure $record)
            {
            }

            public function log($level, string|Stringable $message, array $context = []): void
            {
                ($this->record)((string) $message, $context);
            }
        };
    }

    /**
     * @param list<string> $features
     */
    private function token(array $features, ?string $role = null): BaseStorageApiToken
    {
        return new class ($features, $role) extends BaseStorageApiToken {
            /** @param list<string> $projectFeatures */
            public function __construct(
                private readonly array $projectFeatures,
                private readonly ?string $userRole,
            ) {
                parent::__construct([], '', AuthType::STORAGE_TOKEN);
            }

            public function getFeatures(): array
            {
                return $this->projectFeatures;
            }

            public function getRole(): ?string
            {
                return $this->userRole;
            }

            public function getAllowedComponents(): ?array
            {
                return null;
            }

            public function getPermissions(): array
            {
                return [];
            }

            public function getProjectId(): string
            {
                return '123';
            }

            public function isAdminToken(): bool
            {
                return $this->userRole !== null;
            }

            public function isCustomRoleToken(): bool
            {
                return $this->userRole === null;
            }
        };
    }
}
