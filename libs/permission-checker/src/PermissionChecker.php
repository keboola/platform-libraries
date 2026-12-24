<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker;

use Closure;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\Authz\AuthzDecision;
use Keboola\PermissionChecker\Authz\AuthzStage;
use Keboola\PermissionChecker\Authz\ConditionalServiceActionCheckInterface;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Exception\AuthzComparisonSkippedException;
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

    /** @var list<class-string> check classes whose rule has been recorded as deciding */
    private array $recordedRules = [];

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

        if ($stage === AuthzStage::SHADOW) {
            $this->checkByRules($token, $adaptedToken, $checkers);
            return;
        }

        $questions = [];
        foreach ($checkers as $checker) {
            $checks = $stage === AuthzStage::ENFORCED && $checker instanceof ServiceActionCheckInterface
                ? $checker->getAuthzChecks()
                : [];

            if ($checks === []) {
                if ($stage === AuthzStage::ENFORCED && $checker instanceof ServiceActionCheckInterface) {
                    $this->recordDecidingRule($token, $checker);
                }
                $checker->checkPermissions($adaptedToken);
                continue;
            }

            if ($checker instanceof ConditionalServiceActionCheckInterface) {
                foreach ($checker->getRequiredChecks() as $required) {
                    $required->checkPermissions($adaptedToken);
                }
            }
            array_push($questions, ...$checks);
        }

        if ($questions === []) {
            return;
        }

        foreach ($this->ask($token, $questions, false) as $decision) {
            if (!$decision->allowed) {
                throw PermissionDeniedException::deniedByAuthorization($decision->action);
            }
        }
    }

    /**
     * Shadow: the rules decide, in their order, and Connection is only compared with them. Building a question or
     * asking it must not change what the caller gets.
     *
     * @param list<PermissionCheckInterface> $checkers
     * @throws PermissionDeniedException
     */
    private function checkByRules(
        BaseStorageApiToken $token,
        StorageApiToken $adaptedToken,
        array $checkers,
    ): void {
        $asked = [];
        $refusal = null;
        foreach ($checkers as $checker) {
            $checks = [];
            if ($checker instanceof ServiceActionCheckInterface) {
                try {
                    if ($checker instanceof ConditionalServiceActionCheckInterface) {
                        foreach ($checker->getRequiredChecks() as $required) {
                            $required->checkPermissions($adaptedToken);
                        }
                    }
                    $checks = $checker->getAuthzChecks();
                } catch (PermissionDeniedException) {
                    // no deciding stage asks about such a check, and its rule below refuses it
                } catch (Throwable $e) {
                    $this->recordFailure($token, ['check' => $checker::class], $e);
                }
            }

            $ruleRefusal = null;
            try {
                $checker->checkPermissions($adaptedToken);
            } catch (PermissionDeniedException $e) {
                $ruleRefusal = $e;
                $refusal ??= $e;
            } catch (Throwable $e) {
                // Without this stage no rule after a refusal would run, so its error must not replace the refusal.
                throw $refusal ?? $e;
            }

            if ($checks !== []) {
                $asked[] = ['checks' => $checks, 'ruleRefusal' => $ruleRefusal];
            }
        }

        $questions = array_merge(...array_column($asked, 'checks'));
        if ($questions !== []) {
            $this->compare($token, $questions, $asked);
        }

        if ($refusal !== null) {
            throw $refusal;
        }
    }

    /**
     * The answer should decide, but the check was not given what the question needs. Once for each check class,
     * so that the call which misses it can be found.
     */
    private function recordDecidingRule(BaseStorageApiToken $token, PermissionCheckInterface $checker): void
    {
        if (in_array($checker::class, $this->recordedRules, true)) {
            return;
        }
        $this->recordedRules[] = $checker::class;

        $this->record('Permission rule decides where Connection should', static fn() => [
            'projectId' => $token->getProjectId(),
            'check' => $checker::class,
        ]);
    }

    /**
     * @param array<string, mixed> $subject what was to be asked
     */
    private function recordFailure(BaseStorageApiToken $token, array $subject, Throwable $e): void
    {
        // The class and code only: a message or a trace of a transport may hold a credential.
        $this->record('Authorization check for comparison failed', static fn() => [
            'projectId' => $token->getProjectId(),
            ...$subject,
            'error' => $e::class,
            'errorCode' => $e->getCode(),
            'previousError' => $e->getPrevious() === null ? null : $e->getPrevious()::class,
        ]);
    }

    /**
     * A record must not change the result of a check, so neither a logger nor the token may throw from here.
     *
     * @param Closure(): array<string, mixed> $context
     */
    private function record(string $message, Closure $context): void
    {
        try {
            $this->logger->warning($message, $context());
        } catch (Throwable) {
            // there is nowhere left to report it
        }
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

                $this->record('Authorization check differs from the permission rule', static fn() => [
                    'projectId' => $token->getProjectId(),
                    'checks' => array_map(static fn(AuthzCheck $c) => $c->toArray(), $rule['checks']),
                    'ruleAllowed' => $ruleAllowed,
                    'checkAllowed' => $checkAllowed,
                    'deniedBy' => $denied === [] ? null : $denied[0]->deniedBy,
                ]);
            }
        } catch (AuthzComparisonSkippedException) {
            // the client has recorded it
        } catch (Throwable $e) {
            $actions = array_values(array_unique(array_map(static fn(AuthzCheck $c) => $c->action, $checks)));
            $this->recordFailure($token, ['actions' => $actions], $e);
        }
    }
}
