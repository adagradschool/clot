# Restate's tests, and where clot stands

Restate has two public suites in [restatedev/e2e](https://github.com/restatedev/e2e) (MIT): 59 tests
of what workflows can do, and 47 of running the server. They drive a server in Docker through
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
| Signals | 3 | 2 | failing on purpose |
| ServiceToServiceCommunication | 5 | 4 | delayed calls |
| State | 3 | 2 | listing and clearing values |
| Combinators | 11 | 3 | races, failing on purpose |
| SignalsFuzz | 1 | 0 | races. `dst_tests.blood` does much of this already |
| UserErrors | 10 | 0 | failing on purpose, retries |
| RunRetry | 3 | 0 | retries |
| RunFlush | 1 | 0 | nothing: to look at |
| Cancellation, KillInvocation | 3 | 0 | cancelling |
| Preemption, ServiceToServiceScopeConcurrency | 4 | 0 | concurrency limits |
| GetStateWithProjection, Custom, ProxyRequestSigning | 4 | 0 | about Restate's SDKs and HTTP protocol, so not planned |
| Ingress | 2 | 0 | an HTTP API (raw bodies, headers) |

## Running the server (47)

| Suite | Tests | Ported | Waiting for |
|---|---|---|---|
| IngressTest | 5 | 3 | expiry of old requests; private handlers |
| AwakeableIngressEndpointTest | 2 | 1 | failing on purpose |
| JournalRetentionTest, RestartAsNewInvocationTest | 3 | 0 | retention, restarting |
| PauseResumeTest, PauseResumeChangingDeploymentTest | 2 | 0 | pausing |
| StatePatchingTest | 1 | 0 | editing values from outside |
| UpgradeTest | 2 | 0 | code versions |
| BackwardCompatibilityTest, ForwardCompatibilityTest | 16 | 0 | a log format that has shipped |
| ConcurrencyLimitTest, PreemptionTest, ScopeIsolationTest | 3 | 0 | concurrency limits and scopes |
| AwakeableLeaderTransferTest | 1 | 0 | replication |
| InvokerMemoryTest | 5 | 0 | memory limits |
| KafkaTest, OpenAPITest, TracingTest | 7 | 0 | Kafka, OpenAPI, tracing |
