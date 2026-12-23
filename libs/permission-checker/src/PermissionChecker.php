<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\Authz\AuthzDecision;
use Keboola\PermissionChecker\Authz\AuthzStage;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Exception\AuthzSubjectInvalidException;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Throwable;

/**
 * Decides whether a token may do an action. Without a client every check is decided by its own rule. With a client,
 * the stage of the project says whether the rule or Connection decides, for the checks Connection can answer.
 */
class PermissionChecker
{
    private readonly LoggerInterface $logger;

    public function __construct(
        private readonly ?AuthzClientInterface $authzClient = null,
        ?LoggerInterface $logger = null,
    ) {
        $this->logger = $logger ?? new NullLogger();
    }

    /**
     * @throws PermissionDeniedException
     * @throws AuthzSubjectInvalidException
     * @throws AuthzUnavailableException
     */
    public function checkPermissions(BaseStorageApiToken $token, PermissionCheckInterface $checker): void
    {
        $this->checkAllPermissions($token, [$checker]);
    }

    /**
     * Passes only when every check does. Connection is asked about all of them at once.
     *
     * @param list<PermissionCheckInterface> $checkers
     * @throws PermissionDeniedException
     * @throws AuthzSubjectInvalidException
     * @throws AuthzUnavailableException
     */
    public function checkAllPermissions(BaseStorageApiToken $token, array $checkers): void
    {
        $adaptedToken = StorageApiToken::fromTokenInterface($token);
        $stage = $this->authzClient === null ? AuthzStage::LEGACY : $adaptedToken->getAuthzStage();

        $asked = [];
        foreach ($checkers as $checker) {
            $checks = $stage !== AuthzStage::LEGACY && $checker instanceof ServiceActionCheckInterface
                ? $checker->getAuthzChecks()
                : [];

            if ($checks === []) {
                $checker->checkPermissions($adaptedToken);
                continue;
            }

            $asked[] = [
                'checks' => $checks,
                'ruleRefusal' => $stage === AuthzStage::SHADOW
                    ? $this->refusalOfRule($checker, $adaptedToken)
                    : null,
            ];
        }

        $questions = array_merge(...array_column($asked, 'checks'));
        if ($questions === []) {
            return;
        }

        if ($stage === AuthzStage::SHADOW) {
            $this->compare($token, $questions, $asked);

            $refusals = array_filter(array_column($asked, 'ruleRefusal'));
            if ($refusals !== []) {
                throw reset($refusals);
            }

            return;
        }

        foreach ($this->ask($token, $questions, false) as $decision) {
            if (!$decision->allowed) {
                throw PermissionDeniedException::deniedByAuthorization($decision->action);
            }
        }
    }

    private function refusalOfRule(
        PermissionCheckInterface $checker,
        StorageApiToken $token,
    ): ?PermissionDeniedException {
        try {
            $checker->checkPermissions($token);
        } catch (PermissionDeniedException $e) {
            return $e;
        }

        return null;
    }

    /**
     * @param non-empty-list<AuthzCheck> $checks
     * @return list<AuthzDecision>
     */
    private function ask(BaseStorageApiToken $token, array $checks, bool $compareOnly): array
    {
        assert($this->authzClient !== null);

        $decisions = [];
        foreach (array_chunk($checks, AuthzClientInterface::MAX_CHECKS) as $chunk) {
            $answers = $this->authzClient->check($token, $chunk, $compareOnly);
            if (count($answers) !== count($chunk)) {
                throw new AuthzUnavailableException();
            }
            foreach ($chunk as $i => $check) {
                if (!isset($answers[$i]) || $answers[$i]->action !== $check->action) {
                    throw new AuthzUnavailableException();
                }
                $decisions[] = $answers[$i];
            }
        }

        return $decisions;
    }

    /**
     * Records where Connection would decide differently than the rule. Nothing that happens here reaches the caller.
     *
     * @param non-empty-list<AuthzCheck> $checks
     * @param list<array{checks: list<AuthzCheck>, ruleRefusal: ?PermissionDeniedException}> $asked the same
     *     checks grouped by the rule they come from, with its refusal
     */
    private function compare(BaseStorageApiToken $token, array $checks, array $asked): void
    {
        try {
            $decisions = $this->ask($token, $checks, true);

            // A rule answers for all of its checks at once, so it is compared with all of their answers.
            $offset = 0;
            foreach ($asked as $rule) {
                $answers = array_slice($decisions, $offset, count($rule['checks']));
                $offset += count($rule['checks']);

                $denied = array_values(array_filter($answers, static fn(AuthzDecision $d) => !$d->allowed));
                $ruleAllowed = $rule['ruleRefusal'] === null;
                $checkAllowed = $denied === [];
                if ($checkAllowed === $ruleAllowed) {
                    continue;
                }

                $this->logger->warning('Authorization check differs from the permission rule', [
                    'projectId' => $token->getProjectId(),
                    'checks' => array_map(static fn(AuthzCheck $c) => $c->toArray(), $rule['checks']),
                    'ruleAllowed' => $ruleAllowed,
                    'checkAllowed' => $checkAllowed,
                    'deniedBy' => $denied === [] ? null : $denied[0]->deniedBy,
                ]);
            }
        } catch (Throwable $e) {
            // The class and code only: a message or a trace of a transport may hold a credential.
            $this->logger->warning('Authorization check for comparison failed', [
                'projectId' => $token->getProjectId(),
                'actions' => array_values(array_unique(array_map(static fn(AuthzCheck $c) => $c->action, $checks))),
                'error' => $e::class,
                'errorCode' => $e->getCode(),
                'previousError' => $e->getPrevious() === null ? null : $e->getPrevious()::class,
            ]);
        }
    }
}
