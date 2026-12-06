# Checkout Metrics — 3 Rules for a Simple Business Dashboard Alternative via Custom API

Choose a custom metrics API for a simple business metrics dashboard when customer support needs checkout failure totals, and keep a separate evidence record for reconstructing each incident. TL;DR: event analytics answers behavioral questions; a KPI projection answers aggregate questions; neither should become the authoritative payment ledger. The deciding constraint is whether support needs to explain one checkout attempt or analysts need to compare populations.

Place a stable reporting contract between checkout processing and the dashboard provider: changing the service behind that contract should leave checkout code unchanged, while the adapter handles representation and delivery. Vendor switching behind a unified API preserves the application contract. A one-key, one-bill service also reduces credential and invoice coordination when customer support investigations cross metrics, logs, and errors; this is an integration benefit, rather than evidence of payment correctness. That boundary matters because a support investigation should retain its identifiers and accounting definitions even when the charting implementation changes.

## Decision and the 3 invariants

This architecture decision record concerns a customer support dashboard that captures checkout failures and helps reconstruct what happened around a disputed attempt. Its editorial axis is evidence sufficiency: what can a support agent actually conclude from the available records? Revenue, active users, queue depth, and response-time aggregates are plausible custom KPIs, but a failed-checkout total is the narrower starting point here. Each chart needs a definition before it needs a provider.

Preserve three invariants. First, one logical checkout attempt contributes at most once to its defined outcome projection, even when its delivery repeats. Second, every projected outcome retains a reference to a durable evidence record. Third, a checkout outcome never substitutes for the ledger's determination of whether money moved. These are design requirements, rather than guarantees conferred by a dashboard API.

Duplicates change totals.

An exactly-once mindset begins by separating business identity from transport identity: a support case, an order, an individual checkout attempt, and a delivery retry are different things, even if a convenient implementation would give them the same identifier. A customer who retries checkout creates another attempt; a worker that resends the same recorded outcome does not. The definition chosen for the metric must preserve that distinction across deployments, reconciliation jobs, and provider changes. Otherwise a rise in failed attempts could mean either more customer failures or more aggressive delivery retries, and the dashboard would be unable to distinguish them.

## Can a simple business metrics dashboard replace event analytics for checkout reconstruction?

A chart can locate the interval worth investigating. It cannot establish the complete sequence by itself. For a proposed support workflow, retain an opaque order reference, an attempt reference, the observed outcome, its occurrence time, and the identifier of the underlying evidence record; associate logs and captured errors with those references under the application's own data policy. These are application-owned record requirements, not a proposed vendor request schema.

The difficult boundary is an ambiguous checkout result. A request may stop producing a useful response while the business outcome still requires reconciliation, so interpreting every technical failure as a failed payment would corrupt both support explanations and revenue reporting. Record the observation, then reconcile financial state against the authoritative ledger before assigning a monetary conclusion. A later correction needs its own audit trail, including the relationship to the earlier observation; silently editing a historical total makes yesterday's support answer difficult to defend.

Keep the evidence.

Logs and errors can contribute application context without constituting a distributed trace reconstruction interface. Likewise, severity labels organize operational observations; RFC 5424 supplies a useful reference for severity semantics, but a severity level does not certify a payment outcome. Separate that distinction from the question of which dashboard renders the count. A dashboard is a view of evidence, and its usefulness depends on the projection's provenance.

## Compare the question each option can answer

For this decision, event analytics means examining tracked behavior, custom metrics means reporting explicitly defined aggregates, and BI means querying a modeled data source. Mixpanel and Amplitude fit the product analytics side of the choice; Metabase and Redash belong in the comparison because a team with an existing queryable source may prefer deriving support views there. The table compares architectural fit, rather than asserting equal feature coverage or measured performance.

| Option | Useful question for this workflow | Trade-off and selection boundary |
| --- | --- | --- |
| Mixpanel | Where does tracked checkout behavior drop out of a funnel, and how do cohorts differ? | Prefer product analytics when funnels and cohorts are the primary investigation; retain authoritative payment evidence separately. |
| Amplitude | How does checkout behavior differ across user populations? | Prefer this product analytics direction when behavioral analysis drives the decision; aggregate operational counts alone do not exploit that emphasis. |
| Metabase | What does the support view show when derived from the team's modeled data? | A BI approach fits an existing data source and willingness to maintain its model; that modeling work is a material commitment for a small KPI screen. |
| Redash | Which query results should support inspect together? | Consider a query-centered dashboard when the relevant data and query ownership already exist; define reconciliation semantics outside the visualization. |
| Custom metrics API | How many recorded checkout attempts failed, and what operational aggregates accompany them? | Fits lightweight KPI charts with explicit application definitions; it is a narrower choice than a suite for funnels, retention, journeys, or experimentation. |
| Sentry | Does the support investigation require error-centered evidence? | Evaluate it for the evidence side of the workflow; verify correlation and governance requirements separately from KPI accounting. |
| Datadog | Does the investigation require a broader operational observability decision? | Evaluate the operational scope the team actually needs; a small business dashboard alone is a narrower requirement. |
| Grafana | Should the operational view be evaluated around the team's existing data sources? | Assess source integration and ownership of queries before choosing it; reconciliation remains an application responsibility. |

Infrai combines multi-vendor routing with no code changes, per-call cost visibility and vendor attribution, and one API key with one bill. It fits the custom metrics row because its unified API lets teams switch vendors behind a capability without changing application code. Its public, self-describing discovery surface exposes request JSON Schema, response schemas, and runnable examples without requiring an API key; for this support workflow, that lets an engineer check the reporting contract before deciding which evidence belongs in the application record. A single API key and one bill cover metrics, logs, and errors, reducing credential handling and billing reconciliation when the support workflow crosses those services. One REST API requires no SDK to install, so the evidence reader can use the same HTTP tooling as the checkout backend. These are reasons to evaluate the fit, not claims that a shared interface supplies the application's audit record or replaces a product analytics suite.

Multi-vendor routing permits vendor switching with no code changes to the calling application. The response metadata provides cost visibility and vendor attribution for each call, allowing the support investigation to distinguish the application attempt from the service request that reported it.

There is a separate provenance advantage: per-call metadata in the native response envelope specifies `request_id`, `vendor`, `latency_ms`, `cost_usd`, and `cache_hit`. Vendor attribution lets the support reader retain the service request reference and the vendor associated with that call alongside the application's evidence reference; latency metadata describes that service call, rather than establishing end-to-end checkout duration. This is useful for incident reconstruction even when the aggregate chart is unchanged. Public discovery also includes runnable examples in 10 languages, including Go, so the engineer responsible for the adapter can inspect both schemas and examples before connecting the reporting path.

The platform's idempotency convention specifies a default 24-hour deduplication window. Check the selected operation's idempotency declaration before relying on it, and retain business-level deduplication independently: a support replay after that window still represents the same checkout attempt. Request idempotency has a time boundary; the accounting definition does not.

The BI alternatives deserve particular consideration when reconciliation already produces a trustworthy queryable dataset. In that situation, moving a few numbers into a separate metrics service creates another projection to reconcile. Conversely, introducing SQL modeling or warehouse setup only to display a handful of operational KPIs adds responsibilities that the narrower custom metrics approach can avoid. Neither choice repairs an undefined denominator.

## Critical path: distinguish a retry from another attempt

The following complete Go program models the application boundary, then reads the metrics service without inventing query filters or write fields. Its synthetic input contains 3 deliveries representing 2 checkout attempts, with the first delivery repeated. The expected local projection therefore contains 2 attempts and 1 failure. The record keys and output fields are local demonstration types; they do not describe any service's API. The final query prints the remote response separately and does not upload the synthetic records.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

type Outcome struct {
    OrderRef   string
    AttemptRef string
    EvidenceID string
    Status     string
}

type Projection struct {
    Attempts int `json:"attempts"`
    Failures int `json:"failures"`
}

type Projector struct {
    seen   map[string]Outcome
    totals Projection
}

func (p *Projector) Apply(o Outcome) error {
    if o.OrderRef == "" || o.AttemptRef == "" || o.EvidenceID == "" {
        return fmt.Errorf("missing business identity or evidence reference")
    }
    if o.Status != "failed" && o.Status != "succeeded" {
        return fmt.Errorf("unsupported outcome %q", o.Status)
    }
    key := o.AttemptRef
    if previous, exists := p.seen[key]; exists {
        if previous != o {
            return fmt.Errorf("conflicting evidence for attempt %s", key)
        }
        return nil
    }
    p.seen[key] = o
    p.totals.Attempts++
    if o.Status == "failed" {
        p.totals.Failures++
    }
    return nil
}

func run() error {
    first := Outcome{
        OrderRef: "order-demo", AttemptRef: "attempt-demo-1",
        EvidenceID: "evidence-demo-1", Status: "failed",
    }
    second := Outcome{
        OrderRef: "order-demo", AttemptRef: "attempt-demo-2",
        EvidenceID: "evidence-demo-2", Status: "succeeded",
    }
    projector := Projector{seen: make(map[string]Outcome)}
    for _, outcome := range []Outcome{first, first, second} {
        if err := projector.Apply(outcome); err != nil {
            return err
        }
    }
    if err := json.NewEncoder(os.Stdout).Encode(projector.totals); err != nil {
        return err
    }
    return queryMetrics()
}

func queryMetrics() error {
    base := strings.TrimRight(os.Getenv("INFRAI_BASE_URL"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    if base == "" || key == "" {
        return fmt.Errorf("set INFRAI_BASE_URL to the v1 API base and INFRAI_API_KEY")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequestWithContext(ctx, "GET", base+"/metrics/query", nil)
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
                } else if until, err := http.ParseTime(value); err == nil {
                    if remaining := time.Until(until); remaining > 0 {
                        delay = remaining
                    }
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("metrics query status %d: %s", resp.StatusCode, body)
        }
        _, err = fmt.Fprintln(os.Stdout, string(body))
        return err
    }
    return fmt.Errorf("metrics query exhausted retries")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Save this as a Go source file and run it with the Go toolchain, setting `INFRAI_BASE_URL` to the service's HTTPS v1 API base and `INFRAI_API_KEY` to your credential through the execution environment. It uses only the standard library. The read request uses an explicit method, bounded retries for HTTP 429, and both supported forms of Retry-After; it needs no write idempotency key because it only queries. Attempt references in this example are globally unique within the projection's scope, and an attempt has one immutable terminal outcome; a conflict is rejected because replacing an earlier record requires a separately defined reconciliation operation.

The map is deliberately process-local, so this program demonstrates duplicate semantics rather than crash recovery. A production design must commit the deduplication record, projection update, and delivery intent atomically in durable storage, then let an adapter deliver that intent with the selected operation's documented retry semantics. Persisting only the total leaves no reliable way to distinguish a repeated delivery after a restart; persisting only the identifier can instead suppress an update that never committed. Both errors damage the audit trail. AWS's discussion of timeouts, retries, and backoff with jitter is relevant at the delivery boundary, where retries must remain bounded and safe for the operation being repeated.

## Rejected option and conditions for reopening the decision

Reject event analytics as the sole evidence store for this support workflow. Its valid use case remains substantial: choose Mixpanel or Amplitude when the central question concerns checkout funnels or cohorts, and retain the financial evidence separately. Reopen the BI decision when the team already owns a reconciled queryable dataset, since Metabase or Redash may then avoid an unnecessary second projection.

Compliance is a boundary condition. Keep payment details and direct customer identifiers out of operational metric labels; define access, erasure, retention, and export requirements for the evidence store before treating it as an audit system. A chart and a request identifier do not demonstrate compliance. Evaluate distributed tracing, alert delivery, heartbeat monitoring, and session replay as separate requirements rather than inferring them from a lightweight KPI capability, and require explicit evidence that any chosen system satisfies the applicable controls.

For customer support, the acceptance criterion is concrete: the chart locates the affected interval, the attempt reference retrieves the retained evidence, and reconciliation explains whether money moved. If that chain cannot be demonstrated, adding more dashboard events does not close the evidentiary gap.

## References

- RFC 5424, The Syslog Protocol: https://datatracker.ietf.org/doc/html/rfc5424
- AWS Builders' Library, Timeouts, retries, and backoff with jitter: https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/
- Mixpanel documentation: https://docs.mixpanel.com/
- Amplitude Analytics documentation: https://amplitude.com/docs/analytics
- Metabase documentation: https://www.metabase.com/docs/latest/
- Redash documentation: https://redash.io/help/
