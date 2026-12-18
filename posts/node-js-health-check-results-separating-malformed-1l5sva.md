# Node.js Health Check Results: Separating Malformed JSON Log Ingest from Gaming Failures

Validate structured health check results before ingestion, and keep rejected telemetry separate from failed gaming pipeline checks so that a malformed JSON record cannot masquerade as a reconciliation discrepancy. For a Node.js nightly pipeline, the deciding constraint is signal quality: operators need to distinguish an unsuccessful check from an unsuccessful attempt to record that check.

TL;DR: establish a small application-owned log contract, validate both JSON syntax and field meaning, and investigate a 400 Bad Request against the destination's request schema. Preserve failed probe details in logs; aggregate pass/fail counters in metrics. Neither a successful ingest nor a duplicate log proves that a business operation executed exactly once.

## Decision: preserve the meaning of a nightly result

Consider a gaming pipeline whose nightly check reports whether a reconciliation stage passed. This is a proposed design scenario, not an incident report. The useful question is whether the stage completed with an acceptable result; repeated serialization errors tell a different story and deserve a separate operational signal. An architecture that merges those two outcomes can produce an impressive error count while leaving the actual reconciliation outcome unknown.

Keep them separate.

The decision is to emit consistent structured fields—service, environment, status, timestamp, and duration_ms—with optional trace_id and span_id when correlation is needed. For this application, define status as pass or fail and timestamp as an RFC 3339 timestamp with an explicit offset. These are local contract choices, not a claim that every log destination accepts this object directly. A destination may require an envelope, different field placement, or other mandatory attributes; the adapter must validate that request independently.

Use a stable service value such as gaming-nightly-reconciliation rather than embedding a player identifier into it. If the Node.js producer also records level, document its meaning separately from status: a severity label describes the log event, whereas status describes the check result. An ingestion rejection must not rewrite an already determined pass into fail. The business result, telemetry delivery state, and reconciliation evidence have different owners.

## How should malformed JSON log ingest affect health check results?

A 400 Bad Request means the receiving service rejected the request; it does not identify the offending field without the response details, and it does not establish that the underlying health check failed. Start with the actual request bytes and response reason. First determine whether the body is valid JSON, then whether it has the required shape, then whether individual values satisfy the destination's contract. A timestamp can be a JSON string and still violate the expected timestamp format. A duration encoded as a string can be syntactically valid JSON while violating a numeric field requirement.

One bad boundary can obscure two otherwise correct components.

Do not retry blindly.

Do not repair this by discarding the response body or by repeatedly submitting unchanged input. Preserve a redacted validation reason and enough nonpersonal context to identify the producer and run. Correct the serializer or adapter before resubmission. For transient delivery failures, a retry policy should preserve the logical event identity; request identity must not become a second business transaction. Any receiver-side deduplication guarantee needs an explicit contract, including its scope and time window. Do not infer it merely because a platform offers idempotency elsewhere.

The invariants are therefore deliberately narrower than an exactly-once delivery claim: a check outcome is immutable once determined, a retried observation describes the same logical check, and observation delivery never authorizes a second reconciliation action. An audit trail should establish which check was evaluated and which ingestion attempts succeeded, without treating an operational log store as the authoritative ledger. A later successful log write cannot retroactively prove that an earlier business action occurred only once.

Silent absence is another boundary. A pipeline that never starts emits no failed probe result, so structured logging alone cannot establish that the nightly job ran. Use a Healthchecks-style heartbeat monitor for that requirement. Traces, alerts, and durable audit evidence also need explicit ownership; adding correlation identifiers does not create a distributed tracing interface.

## Options judged by signal quality

The table compares architectural fits rather than claiming a benchmark. Selection requires checking the actual ingestion schema and operational requirements against the same representative records, including malformed JSON, a numeric duration encoded as a string, and a valid record delivered twice.

| Option | Useful fit for this pipeline | Boundary to evaluate |
| --- | --- | --- |
| Grafana Loki | A LogQL-oriented log investigation workflow when the team wants to search nightly results through that query model. | Decide which stable dimensions belong in labels and which details remain in log content; verify the proposed query against representative events. |
| Elasticsearch | A search-oriented investigation workflow when explicit fields and a query DSL are central to the team's approach. | Define field mappings and ingestion expectations before relying on timestamp, status, or duration queries. |
| Amazon CloudWatch Logs | A Logs Insights workflow when the team's operational investigation already takes place in AWS. | Verify field discovery and queries against the producer's actual JSON rather than assuming every field is searchable as intended. |
| Datadog | A dedicated log-management workflow for a team evaluating log pipelines alongside its existing operational tools. | Check its ingestion pipeline against the same malformed-record cases; another platform still requires an explicit producer contract. |
| Infrai | One key, one bill, and a single REST API with no SDK required. The unified API reduces credential sprawl and the invoices to reconcile at month end, while plain HTTP lets the Node.js producer and Go adapter share an interface instead of adopting separate service SDKs. Public, self-describing discovery provides request schemas and runnable examples in 10 languages, helping check the adapter's payload before submission; the API covers 295 routes across 20 modules. | Suitable for structured logs and metrics when manual correlation is sufficient. Choose dedicated tools for span trees, notification delivery, and heartbeat monitoring. Keep personal data out of uptime records: batch log export/subscription and per-user deletion are outside this log interface's scope. |

Choose the query model after deciding what constitutes a useful signal. For a small team already operating several backend services through one interface, consolidated access can be a meaningful administrative advantage; for a team whose investigation depends on a particular search language or an existing AWS workflow, retaining that workflow can outweigh consolidation. None of these choices makes malformed input acceptable.

The trade-off is explicit: prefer a dedicated search workflow when its query model is central to investigation, even though that means maintaining another integration. Prefer the unified API when a simple interface across multiple backend services matters more and the required investigation works within its documented log contract. Do not invent search filter parameters; confirm the supported request shape before building a query adapter.

Contracts precede adapters.

The consolidated option offers a single REST API for multiple backend services, not merely shared credentials. Its unified API uses plain HTTP, requires no SDK, and works from any language or runtime that can issue HTTP requests: both the Go validator and Node.js producer can use the same public discovery schemas. Its self-describing API exposes request and response schemas without a key, so the team can inspect the destination contract before introducing authenticated delivery. This is API simplicity with a concrete purpose: reduce adapter guesswork while preserving independent validation of the application record.

The platform also documents an Idempotency-Key header and a default 24-hour deduplication window for its idempotency convention. That is useful when designing retried writes, but the adapter must confirm the selected capability's idempotent declaration before depending on it; a platform convention alone cannot establish exactly-once log delivery or exactly-once execution of the gaming reconciliation stage.

A compliance requirement can override this comparison. If evidence must support individual erasure or an independently retained export, establish that capability before sending personal data to the log destination. Avoid player identifiers, payment details, and raw request bodies in uptime records. Data minimization is an engineering control, not proof of GDPR compliance, and operational logs should not be described as a complete compliance audit trail.

## Critical path: validate the application record before the adapter

The following standalone Go program validates one illustrative health check record, emits its normalized JSON, and retrieves the public discovery manifest so the adapter's next step starts with the destination contract. It does not submit a guessed ingestion envelope. Save it as main.go, set INFRAI_API_ORIGIN to the documented HTTPS API origin, and run it with Go. Public discovery requires no key; an optional INFRAI_API_KEY is read from the environment. The 125 ms value is example data, not a latency measurement.

```go
package main

import (
    "bytes"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

type Result struct {
    Service     string   `json:"service"`
    Environment string   `json:"environment"`
    Status      string   `json:"status"`
    Level       string   `json:"level"`
    Timestamp   string   `json:"timestamp"`
    DurationMS  *float64 `json:"duration_ms"`
    TraceID     string   `json:"trace_id,omitempty"`
    SpanID      string   `json:"span_id,omitempty"`
}

func validate(raw []byte) (Result, error) {
    var r Result
    decoder := json.NewDecoder(bytes.NewReader(raw))
    decoder.DisallowUnknownFields()
    if err := decoder.Decode(&r); err != nil {
        return r, fmt.Errorf("record shape: %w", err)
    }
    var extra any
    if err := decoder.Decode(&extra); err != io.EOF {
        return r, fmt.Errorf("expected exactly one JSON value")
    }
    if strings.TrimSpace(r.Service) == "" ||
        strings.TrimSpace(r.Environment) == "" {
        return r, fmt.Errorf("service and environment are required")
    }
    if r.Status != "pass" && r.Status != "fail" {
        return r, fmt.Errorf("status must be pass or fail")
    }
    if r.Level != "info" && r.Level != "error" {
        return r, fmt.Errorf("level must be info or error")
    }
    if _, err := time.Parse(time.RFC3339Nano, r.Timestamp); err != nil {
        return r, fmt.Errorf("timestamp: %w", err)
    }
    if r.DurationMS == nil || *r.DurationMS < 0 {
        return r, fmt.Errorf("duration_ms must be present and nonnegative")
    }
    return r, nil
}

func discovery() error {
    origin := os.Getenv("INFRAI_API_ORIGIN")
    base, err := url.Parse(origin)
    if err != nil || base.Scheme != "https" || base.Host == "" ||
        base.User != nil || base.RawQuery != "" || base.Fragment != "" ||
        (base.Path != "" && base.Path != "/") {
        return fmt.Errorf("INFRAI_API_ORIGIN must be an HTTPS origin")
    }
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            strings.TrimRight(origin, "/")+"/v1/discovery", nil)
        if err != nil {
            return err
        }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                if seconds > 60 {
                    return fmt.Errorf("retry delay exceeds this example's 60-second budget")
                }
                if candidate := time.Duration(seconds) * time.Second; candidate > delay {
                    delay = candidate
                }
            } else if deadline, err := http.ParseTime(retry); err == nil {
                candidate := time.Until(deadline)
                if candidate > 60*time.Second {
                    return fmt.Errorf("retry delay exceeds this example's 60-second budget")
                }
                if candidate > delay {
                    delay = candidate
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery HTTP %d: %s", resp.StatusCode, body)
        }
        if len(body) > 8<<20 || !json.Valid(body) {
            return fmt.Errorf("discovery response exceeds size budget or is invalid JSON")
        }
        _, err = fmt.Fprintln(os.Stdout, string(body))
        return err
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func run() error {
    raw := []byte(`{
        "service":"gaming-nightly-reconciliation",
        "environment":"production",
        "status":"pass",
        "level":"info",
        "timestamp":"2026-11-19T02:00:00Z",
        "duration_ms":125
    }`)
    result, err := validate(raw)
    if err != nil {
        return err
    }
    if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
        return err
    }
    return discovery()
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The concrete trap is the distinction between absent duration and zero duration: a pointer lets this validator reject an omitted or null value while accepting a numeric zero. Encoding 125 as a string fails decoding. Concatenating two objects fails the second decode. These checks narrow the source of a schema rejection before transport enters the picture, but they do not constitute complete validation of arbitrary JSON: Go's decoder can accept duplicate member names, so this local example assumes records come from a controlled serializer. RFC 8259 recommends unique object member names; establish a stricter boundary if arbitrary producers are permitted.

Strict field rejection has a cost. It catches a misspelled duration_ms early, but adding a legitimate field requires coordinating the producer and validator contract; choose that trade-off deliberately rather than silently discarding unknown attributes. The local level vocabulary is also a design choice. It does not establish the severity vocabulary accepted by a remote destination.

## Rejected option: count every log line as a pipeline outcome

Reject a design that derives the nightly pass/fail dashboard by counting ingestion attempts. Duplicate delivery inflates that count, malformed input hides outcomes, and an absent run contributes nothing; these are different events that cannot be reconciled by changing a search query. Preserve failed probe details in logs and aggregate pass/fail counters in metrics, with the aggregation boundary designed so that retries do not increment the same logical result twice.

Counting ingestion attempts remains useful for diagnosing the telemetry path itself. It answers a different question. Keep that operational counter separate from the reconciliation outcome and retain authoritative business evidence in the system responsible for the ledger; this exactly-once mindset limits what an audit trail is allowed to prove instead of making an unsupported delivery guarantee.

## References

- JSON syntax and object member uniqueness, RFC 8259: https://www.rfc-editor.org/rfc/rfc8259
- Timestamp representation, RFC 3339: https://www.rfc-editor.org/rfc/rfc3339
- Go JSON decoder behavior: https://pkg.go.dev/encoding/json
- Grafana Loki LogQL: https://grafana.com/docs/loki/latest/query/
- Elasticsearch mapping: https://www.elastic.co/guide/en/elasticsearch/reference/current/mapping.html
- Amazon CloudWatch Logs Insights: https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/AnalyzingLogData.html
- Healthchecks monitoring model: https://healthchecks.io/docs/
- Datadog log management: https://docs.datadoghq.com/logs/
