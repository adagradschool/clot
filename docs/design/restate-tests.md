# Restate's tests, and where clot stands

Restate has two public suites in [restatedev/e2e](https://github.com/restatedev/e2e) (MIT): 59 tests
of what workflows can do, and 46 of running the server. They drive a server in Docker through
Restate's own SDKs and API, which clot doesn't have, so they can't run against clot unchanged.
`clot/restate_tests.blood` says the same things in Blood, on a simulated disk and clock.

Counted per test in the original (`@Test`, not per parameter).

## Workflows (59)

| Suite | Tests | Ported | Waiting for |
|---|---|---|---|
| CallOrdering | 1 | 1 | |
| Sleep | 2 | 2 | |
| SleepWithFailures | 2 | 2 | |
| KillRuntime, StopRuntime | 2 | 2 | |
| NonDeterminismErrors | 1 | 1 | clot leaves the workflow stuck, so a fix can rescue it. Restate's test kills it |
| WorkflowAPI | 1 | 1 | |
| Signals | 3 | 3 | |
| ServiceToServiceCommunication | 5 | 5 | |
| State | 3 | 3 | |
| Combinators | 11 | 11 | |
| SignalsFuzz | 1 | 1 | |
| UserErrors | 10 | 9 | starting a whole workflow over (1) |
| RunRetry | 3 | 3 | |
| RunFlush | 1 | 0 | doesn't apply: it wants a run to stop until an effect is saved. Clot runs on, and holds back what others can see |
| Cancellation, KillInvocation | 3 | 3 | |
| Preemption, ServiceToServiceScopeConcurrency | 4 | 4 | |
| GetStateWithProjection, Custom, ProxyRequestSigning | 4 | 0 | about Restate's SDKs and HTTP protocol, so not planned |
| Ingress | 2 | 0 | an HTTP API (raw bodies, headers) |

## Running the server (46)

| Suite | Tests | Ported | Waiting for |
|---|---|---|---|
| IngressTest | 5 | 5 | |
| AwakeableIngressEndpointTest | 2 | 2 | |
| JournalRetentionTest, RestartAsNewInvocationTest | 3 | 3 | |
| PauseResumeTest, PauseResumeChangingDeploymentTest | 2 | 2 | clot doesn't pause the second one, and moves it while it keeps failing |
| StatePatchingTest | 1 | 1 | clot makes the change once the workflow that has the key has ended |
| UpgradeTest | 2 | 2 | clot has to be told which version is current. Restate takes the latest |
| BackwardCompatibilityTest, ForwardCompatibilityTest | 16 | 0 | a log format that has shipped |
| ConcurrencyLimitTest, PreemptionTest, ScopeIsolationTest | 3 | 2 | doesn't apply: in Restate the same id can be used once in every scope. In clot an id is one workflow, whatever its pool |
| AwakeableLeaderTransferTest | 1 | 1 | in `server/cluster_tests.blood`, where the leader also changes in the middle of a save |
| InvokerMemoryTest | 4 | 4 | clot has a limit for each workflow, but none for all of them together: those that wait go to disk instead |
| OpenAPITest | 1 | 1 | in `conformance/openapi_check.py`, with the same generator. Clot describes its own API, and not what each workflow takes, which it doesn't know |
| TracingTest | 1 | 1 | clot has one span for a workflow, and one for each step |
| KafkaTest | 5 | 0 | Kafka |
