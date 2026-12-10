# Import Failure Alert Stack: Small SaaS Errors and Silent Run Attribution

Use exception capture, an external heartbeat check, and a small notification poller to detect failed e-commerce imports, adding metrics when the decision depends on a rate or threshold. TL;DR: the simplest useful failure alert stack must distinguish a crashed import from a scheduled import that produces no results, and its alert record must identify the team and cost center responsible for reconciliation. Logs supply context; they should not carry the entire detection contract.

The deciding constraint is cost attribution. An exception can establish that execution failed, yet it cannot establish which scheduled obligation remains unmet, which retry belongs to the original run, or which department should own the investigation. A payment-oriented backend design should preserve those distinctions before choosing a monitoring product. Otherwise, duplicate retries become duplicate incidents while a process that completes without importing anything can appear healthy.

## Decision and accounting invariants

This architecture decision record treats the scheduled import obligation as the unit of accountability. Each expected run receives a stable run identifier, an owner, a cost center, and a result deadline; individual attempts receive separate identifiers because retry activity must remain distinguishable from the obligation it is trying to satisfy. These are proposed application conventions, rather than fields assumed to exist in an observability API. The distinction matters in ledger systems: a transport attempt is evidence of activity, while the business operation determines whether the obligation has been fulfilled.

Retries consume resources.

They do not create new scheduled obligations. The audit trail should associate attempt-level expenditure with one run, preserve the original deadline across retries, and record an explicit resolution when reconciliation establishes that useful results were committed. Cost attribution means identifying the owner and cause of consumption. Query traffic, repeated processing, and operator investigation belong in that accounting model even when their monetary values are not yet available.

There are three invariants. First, a completion signal follows the durable business commit. Second, the import applies repeated deliveries idempotently, so an alerting retry cannot justify another application of the same catalog update. Third, a missing result remains actionable until reconciliation or an authorized exception closes it. Neither a successful process exit nor a delivered Slack message satisfies that last invariant.

An empty import requires a domain decision. A supplier may legitimately provide no changes, so accept an explicit, audited no-change outcome when the import contract allows it. Silence is weaker evidence. For a feed whose contract requires a nonempty result, zero committed results after the deadline is actionable even if no exception was captured.

## How should a small SaaS failure alert stack catch silent imports?

Exception detection answers whether execution reported a crash. A heartbeat check answers whether expected activity arrived on time. A business-result check answers whether that activity fulfilled its obligation. Substituting one for another creates a specific blind spot: sending a heartbeat at process startup lets an import announce activity before it has produced anything useful. Signal completion after commit, and preserve a separate result check when an empty successful run is possible.

For an illustrative policy, suppose a supplier catalog import has a result deadline of 10:00 UTC, a 10-minute grace period, and a poll interval of 60 seconds. These are design inputs, not measured service behavior. A run that remains empty at 10:11 is overdue. The same deadline should survive an attempt restart at 10:06; resetting it would allow retry activity to postpone detection indefinitely. Shorter polling intervals increase query activity, while longer intervals postpone the first opportunity to evaluate an overdue run.

The detector has its own failure boundary.

An unavailable poller cannot deliver a fresh notification, so an external heartbeat check should also cover the poller itself. Collection, evaluation, and delivery are separate responsibilities, and the audit trail should show which one last succeeded. An acceptance response from a destination establishes delivery progress; it does not establish that a person reconciled the missing catalog records. Consider the distinction during reconciliation: if one import has three execution attempts, two notification attempts, and one committed result, the operational record should retain all six activities without creating six obligations or treating six activities as six units of useful output. These are illustrative counts. The original run remains the accounting anchor, while separate attempt identifiers explain where repeated work occurred and why an apparently active pipeline was still overdue. A later commit resolves the obligation but should not erase the evidence that the deadline was missed, because removing that history would make recurring supplier delays difficult to distinguish from successful on-time imports.

## Options and their ownership boundaries

Select the smallest combination that covers exceptions and absent results. The comparison distinguishes a candidate's role from the business contract that the team must define; it does not assume that purchasing a broader tool establishes what a successful import means.

| Option | Useful role | Boundary for this import contract | Attribution consequence |
| --- | --- | --- | --- |
| Sentry | Exception-focused candidate | Pair exception evidence with a scheduled-result check | Associate investigation with the original run |
| Datadog | Candidate to evaluate when a team wants a broader observability workflow | Broader collection still requires an explicit definition of useful import results | Evaluate how telemetry ownership maps to cost centers before consolidating |
| Grafana | Candidate when a team wants to retain its existing telemetry workflow | The scheduled obligation must remain an explicit business input | Preserve run ownership across the chosen data sources |
| Amazon CloudWatch | Candidate for logs and metrics | Richer log context adds query design work; define reliable alert conditions | Include log ingestion in the attribution model |
| Healthchecks | External check for expected scheduled activity | A ping must correspond to the right business milestone | Attribute missing obligations separately from exceptions |
| REST-based collector | Plain REST API for errors and optional metrics, callable from Go without an SDK | Assign notification polling and external heartbeat detection to separate components | Associate per-call cost, vendor, latency, and request metadata with application-owned run records |

Infrai fits the REST-based collector role with one key, one wallet, one bill, and 295 routes across 20 modules; this consolidated interface reduces credential administration and invoice reconciliation when an import workflow uses several backend capabilities. Its public, self-describing discovery surface lets an implementer inspect request and response schemas without a key before connecting the collector. These are integration and accounting advantages, rather than evidence that the platform determines the business success condition.

The trade-off is operational ownership.

This polling design is not suitable for a team requiring managed escalation without maintaining a dispatcher. Evaluate Sentry, Datadog, and Grafana against that requirement rather than assuming the small worker is free of maintenance. This design allocates exception evidence to the collector, notification delivery to the poller, and absent-run detection to an external healthcheck service. Distributed tracing, source-map decoding, crash symbolication, and Session Replay require a separate selection when those capabilities drive incident response; correlation identifiers alone do not establish those capabilities.

Compliance is also a selection boundary. Before sending identifiable supplier or customer data into logs, verify user deletion, export, retention, processing locations, and contractual requirements for US and EU operations. Do not infer those controls from the existence of event ingestion. Cost-center identifiers can serve this design without copying payment details into alerts, but data minimization alone does not establish GDPR compliance or regional availability. The legal text belongs in the review alongside product documentation.

## Critical path: evaluate one obligation deterministically

The following standalone Go program first reads error-group evidence, then isolates the consequential decision: whether one scheduled obligation is overdue without a committed result. Set OBSERVABILITY_BASE_URL to the provider's documented API base ending in /v1 and INFRAI_API_KEY to your credential. The read-only GET /v1/errors/groups request uses no invented filters, preserves the response as raw evidence, and does not assume a response schema. The alert record and run inputs are application-owned examples. An audited no-change outcome would be a separate terminal state in an application that permits it.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

type Obligation struct {
    RunID string
    Owner string
    CostCenter string
    Deadline time.Time
    CommittedResults int
}

type Alert struct {
    ID string `json:"id"`
    RunID string `json:"run_id"`
    Owner string `json:"owner"`
    CostCenter string `json:"cost_center"`
    Reason string `json:"reason"`
}

func readEvidence() error {
    base := strings.TrimRight(os.Getenv("OBSERVABILITY_BASE_URL"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    if !strings.HasPrefix(base, "https://") || key == "" {
        return fmt.Errorf("HTTPS API base and API key are required")
    }
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+"/errors/groups", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            if value := resp.Header.Get("Retry-After"); value != "" {
                if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                    delay = time.Duration(seconds) * time.Second
                } else if deadline, err := http.ParseTime(value); err == nil {
                    delay = time.Until(deadline)
                }
            }
            if delay > time.Minute {
                return fmt.Errorf("retry deferred beyond this worker's wait budget")
            }
            if delay > 0 {
                time.Sleep(delay)
            }
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("error-group query status %d: %s", resp.StatusCode, body)
        }
        _, err = fmt.Fprintln(os.Stdout, string(body))
        return err
    }
    return fmt.Errorf("retry budget exhausted")
}

func evaluate(run Obligation, now time.Time, grace time.Duration) (*Alert, error) {
    if run.RunID == "" || run.Owner == "" || run.CostCenter == "" {
        return nil, fmt.Errorf("run identity and ownership are required")
    }
    if run.Deadline.IsZero() || grace < 0 || run.CommittedResults < 0 {
        return nil, fmt.Errorf("invalid deadline, grace, or result count")
    }
    if run.CommittedResults > 0 || now.Before(run.Deadline.Add(grace)) {
        return nil, nil
    }
    return &Alert{
        ID: run.RunID + ":missing-results",
        RunID: run.RunID,
        Owner: run.Owner,
        CostCenter: run.CostCenter,
        Reason: "no committed results after deadline and grace",
    }, nil
}

func main() {
    if err := readEvidence(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
    deadline := time.Date(2026, time.November, 14, 10, 0, 0, 0, time.UTC)
    run := Obligation{
        RunID: "supplier-catalog-20261114T1000Z",
        Owner: "catalog-operations",
        CostCenter: "commerce-imports",
        Deadline: deadline,
        CommittedResults: 0,
    }
    alert, err := evaluate(run, deadline.Add(11*time.Minute), 10*time.Minute)
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
    if alert == nil {
        return
    }
    if err := json.NewEncoder(os.Stdout).Encode(alert); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Save this as main.go and run it with Go after configuring the two environment variables. Raw error evidence can vary; the synthetic obligation produces the same alert identity because identity depends on the obligation and condition, rather than poll time. The API request is read-only, so its retries do not repeat a write. The one-minute wait budget is illustrative; a deferred retry belongs in durable worker state.

Identity alone isn't delivery.

In a deployed worker, read committed results from authoritative reconciliation state, persist the alert decision and an outbox record in one transaction, and let a dispatcher attempt delivery. Record delivery attempts separately from the alert. For a rate-limited destination, honor Retry-After when supplied and otherwise use bounded exponential backoff; preserve a durable retry record so a process restart does not discard the notification.

A stable identifier cannot make a destination deduplicate messages unless that destination supports the required behavior. An ambiguity window exists when a destination accepts a message and the dispatcher stops before recording its acknowledgment. Document possible duplicate delivery, preserve the alert identity in the message, and make acknowledgment and reconciliation idempotent. An exactly-once mindset starts with recognizing that boundary.

## Rejected option and the conditions that change the decision

A logs-only alert stack is rejected here because absence is the essential signal: the condition must fire even when the expected process emits no event. Searching for an exception string cannot establish that a scheduled obligation was met, and parsing free-form messages moves a business invariant into a fragile query. Logs remain valuable during investigation, especially when an exception lacks request context.

The rejected option has a valid use case. If a team already maintains structured completion records, reliable scheduled evaluation, and a clear owner for those queries, deriving result alerts from that existing system may add less operational work than introducing another collector. The decision changes because the missing-result contract already exists.

Add metrics when the question becomes a threshold question, such as repeated failures across many import attempts; keep exception capture for individual crashes and an external heartbeat for absent activity. Before adoption, walk through four synthetic cases: a crash, no start, an empty completion, and a committed result followed by repeated delivery. Expect an exception alert, an absent-run alert, a missing-result decision under the feed contract, and no second application of the business update. Attribute every investigation to its owning run.

## References

- Sentry documentation: https://docs.sentry.io/
- Datadog documentation: https://docs.datadoghq.com/
- Grafana documentation: https://grafana.com/docs/
- Amazon CloudWatch pricing and log ingestion billing: https://aws.amazon.com/cloudwatch/pricing/
- Healthchecks documentation: https://healthchecks.io/docs/
- Slack incoming webhooks: https://api.slack.com/messaging/webhooks
- GDPR legal text: https://eur-lex.europa.eu/eli/reg/2016/679/oj
