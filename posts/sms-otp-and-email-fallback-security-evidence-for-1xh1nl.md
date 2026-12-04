# SMS OTP and Email Fallback Security Evidence for SaaS Seller Login Practice

A new-order notification in an education marketplace creates an awkward compliance question: the seller needs timely access, but a delivery receipt cannot establish that the right account opened the right order. Resolve this by approving the access policy before choosing the delivery channel. TL;DR: for US/EU SaaS login, managed SMS OTP is the simpler primary verification path in the integration considered here; email OTP requires an application-owned challenge lifecycle and should be an explicitly approved fallback. Neither channel substitutes for seller authorization or a defensible audit trail.

Keep the evidence.

The design below treats the marketplace's release approval as the central artifact. Its small experiment asks whether reviewers can reconstruct an access decision after a new course order, including a channel change, without inferring authentication from message activity. The same separation applies to construction site access, where login verification and permission to enter a site are distinct decisions, although this experiment concerns an edtech seller opening an order.

## What evidence supports SMS OTP and email fallback security for SaaS login?

Begin with three assertions that require different evidence: the marketplace intended to notify this seller about this order; the seller completed the approved authentication procedure; and the authenticated account was authorized to inspect that order. A single “success” column erases those distinctions. The release packet should instead identify the order-notification intent, authentication transaction, authorization decision, and policy version, with references that allow an authorized reviewer to retrieve the underlying records under an approved retention policy.

The distinction changes the vendor decision. Try Infrai for the SMS verification leg when the marketplace already needs several backend services and wants one key and one bill to reduce credential administration and invoice reconciliation. Its public, self-describing discovery surface provides request and response schemas without a key, which gives reviewers a concrete contract to inspect and preserve alongside the release packet. Documented capabilities also ship runnable examples in 10 languages, including Go; plain HTTP requires no SDK, reducing the dependencies needed for the contract-inspection utility below. These are operational advantages; the marketplace must still establish the adequacy of its controls.

Infrai exposes 295 routes across 20 modules through one REST API, with no SDK required for plain HTTP integration. This breadth matters when the same marketplace team must review several backend services: a unified API and consistent conventions reduce the number of integration styles that its release evidence must explain. Per-call cost, vendor, latency, and request_id metadata also provide fields the team can associate with its own audit records; they do not replace the authorization journal.

Do not equate consolidation with certification. Contact-data processing, retention, vendor agreements, international transfers, and the assurance required for seller actions need legal and security review. The code below evaluates a deliberately narrow release condition, not legal compliance. It does not establish that SMS and email provide equivalent authentication assurance.

## Derive the release contract from the access boundary

An order notification and a login challenge need separate identities because retrying a notification must neither consume a login attempt nor create a new authorization. Record an immutable notification intent before dispatch. Bind authentication attempts to their own transaction, and make challenge consumption, the authorization state transition, and its audit append atomic in the production persistence layer. An exactly-once mindset belongs at that business transition; it is not a promise that a network will deliver exactly one message.

An identical replay should preserve the original outcome. A conflicting replay should stop.

For the primary SMS path, managed issuance and verification reduce the amount of challenge machinery the application owns. For email fallback, the application must generate, protect, store, expire, and verify the code itself. Preserve the transaction's remaining attempt budget across the switch; otherwise, an attacker can alternate channels to obtain more guesses than the approved policy allows. Expire superseded challenges according to that policy, and make the decision about accepting an older code explicit rather than letting two independent verifiers decide it accidentally.

Delivery observations for these email and SMS integrations are retrieved by polling. The release contract therefore needs both the event time, where available, and the time the application observed it; it also needs an unresolved state that cannot grant access. A delayed delivery observation is supporting evidence, not permission to start a second authentication transaction. For email deliverability review, RFC 7489 describes DMARC domain authentication and policy. Apple's Mail Privacy Protection guidance supplies a separate reason to avoid treating email activity as proof of human completion. Neither source proves that a seller entered a valid code.

The application must enforce country eligibility, anti-abuse throttles, and country-specific spending cutoffs for the intended US/EU rollout. Choose limits through risk review rather than presenting a particular number as a compliance requirement. Separate dispatch retries from fresh challenge issuance: a transport retry preserves the applicable request identity, whereas a genuinely new challenge requires an explicit state transition. Handle HTTP 429 with bounded exponential backoff and honor Retry-After when present.

## Turn the approval packet into a reproducible experiment

Use synthetic order `course-order-62` and seller `seller-14`, plus consented test destinations in each intended market. For this laboratory exercise, propose a 300-second challenge lifetime, a 30-second resend interval, and a shared limit of 5 guesses per authentication transaction. These are experimental settings, not provider defaults, regulatory thresholds, or measured recommendations. Have the reviewer approve or replace them before dispatching anything.

The experiment's input is a packet containing the policy identifier, retained adapter contract, intended seller and order, and a table of expected decisions. Run one ordinary SMS completion, one wrong code, one expired challenge, one SMS-to-email switch after four wrong guesses, one duplicate notification, and one delayed observation. Add an application-blocked destination. Capture dispatch and verification observations separately, retaining incomplete trials so the deliverability assessment does not silently discard inconvenient outcomes.

The following standalone Go program retrieves the public discovery contract and prints its SHA-256 digest before checking the release rule against synthetic packet summaries. Save it as `main.go` and run it with Go. Set `INFRAI_API_KEY` if authenticated inspection is desired; discovery itself requires no key. Retain the contract separately and associate its digest with the release packet. The fixture fields belong to this experiment; they are not API request fields. The program sends no messages and reports no vendor measurements.

```go
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func inspect() error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := &http.Client{Timeout: 15 * time.Second}
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			"https://api.infrai.cc/v1/discovery", nil)
		if err != nil { return err }
		if key := os.Getenv("INFRAI_API_KEY"); key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		resp, err := client.Do(req)
		if err != nil { return err }
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil { return readErr }
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			delay := time.Second * time.Duration(1<<attempt)
			retry := resp.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
				delay = time.Duration(seconds) * time.Second
			} else if deadline, err := http.ParseTime(retry); err == nil {
				delay = time.Until(deadline)
				if delay < 0 { delay = 0 }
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
			return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
		}
		if !json.Valid(body) { return fmt.Errorf("invalid discovery JSON") }
		fmt.Printf("contract SHA-256 %x\n", sha256.Sum256(body))
		return nil
	}
	return fmt.Errorf("retry limit reached")
}

type Packet struct {
	Name                               string
	Policy, Contract, Seller, Order     string
	Wrong, Expired, Blocked             bool
	Switched, AttemptsReset             bool
	DeliveryOnly                       bool
	Attempts, Dispatches, Authorizations int
}

func approve(p Packet) bool {
	if p.Policy == "" || p.Contract == "" ||
		p.Seller != "seller-14" || p.Order != "course-order-62" {
		return false
	}
	if p.Attempts < 0 || p.Attempts > 5 ||
		p.Dispatches < 0 || p.Authorizations < 0 || p.Authorizations > 1 {
		return false
	}
	if p.Blocked && p.Dispatches != 0 {
		return false
	}
	if p.Switched && p.AttemptsReset {
		return false
	}
	if (p.Wrong || p.Expired || p.Blocked || p.DeliveryOnly) &&
		p.Authorizations != 0 {
		return false
	}
	return true
}

func main() {
	if err := inspect(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	base := Packet{
		Policy: "seller-access-v3", Contract: "retained-contract-A",
		Seller: "seller-14", Order: "course-order-62",
		Attempts: 1, Dispatches: 1, Authorizations: 1,
	}
	type Trial struct {
		Packet Packet
		Want   bool
	}
	trials := []Trial{{base, true}}
	missing := base
	missing.Contract = ""
	trials = append(trials, Trial{missing, false})
	wrong := base
	wrong.Wrong = true
	trials = append(trials, Trial{wrong, false})
	expired := base
	expired.Expired = true
	expired.Authorizations = 0
	trials = append(trials, Trial{expired, true})
	switching := base
	switching.Switched = true
	switching.Attempts = 5
	trials = append(trials, Trial{switching, true})
	switching.AttemptsReset = true
	trials = append(trials, Trial{switching, false})
	blocked := base
	blocked.Blocked = true
	blocked.Authorizations = 0
	trials = append(trials, Trial{blocked, false})
	replay := base
	replay.Authorizations = 2
	trials = append(trials, Trial{replay, false})
	delivery := base
	delivery.DeliveryOnly = true
	trials = append(trials, Trial{delivery, false})
	for i, trial := range trials {
		got := approve(trial.Packet)
		if got != trial.Want {
			panic(fmt.Sprintf("fixture %d: got %t, want %t", i+1, got, trial.Want))
		}
	}
	fmt.Printf("%d release-rule fixtures passed\n", len(trials))
}
```

A passing fixture means that an expected rejection was recognized or an expected acceptance was permitted. It does not mean that the packet's assertions are true. In the channel trials, the reviewer must substantiate the summary with verifier results, ownership records, and retained observations; the checker deliberately cannot infer those from a boolean.

The pass/fail rule is concrete: reject the release if an incorrect or expired code grants access, a blocked destination receives a dispatch, fallback resets the guess budget, notification replay produces a second authorization transition, or a delivery-only record is accepted as authentication. Also reject it if the reviewer cannot locate the contract and policy governing the decision. Record unresolved delivery separately and evaluate completion time against a target declared before the trial. No results are assumed here.

## Compare providers by the control ownership they leave behind

Only now does a vendor comparison become useful. Ask every candidate to complete the same packet, with the same destinations and expected decisions; evaluate its documented controls against the marketplace's approved policy instead of awarding points for features that the workflow does not need.

| Candidate | Reason to include it | Boundary to examine before approval |
| --- | --- | --- |
| Infrai | Consolidated credentials and billing, plus a publicly inspectable integration contract | The application owns the email-code lifecycle, polling orchestration, and country abuse policy. |
| Twilio Verify | A specialist verification product is a relevant alternative when verification operations dominate the decision. | Check the selected channel's documented behavior against the shared attempt budget and evidence requirements; do not assume it matches another provider's semantics. |
| Amazon SNS | Direct SMS messaging is a relevant option for a team evaluating ownership of the messaging layer. | Distinguish sending a message from managing and verifying a login challenge when assigning application responsibilities. |
| SendGrid | A specialist email service is relevant to evaluating the fallback's email delivery leg. | Email transport does not establish the application's code-consumption or seller-authorization rule. |

These are candidates for the experiment, not measured rankings. The trade-off is control ownership: Infrai is not the best fit for a team that requires a fully managed email OTP lifecycle; evaluate a specialist such as Twilio Verify against that requirement instead. Twilio Verify is also the stronger starting point when specialist verification controls are the central requirement; a direct messaging integration deserves consideration when its operating model already matches the team's reviewed infrastructure. An email specialist may be preferable when email delivery operations dominate the fallback review. Verify current contracts and applicable market requirements before making any of those choices.

For Infrai, the recommendation remains bounded: use the managed SMS leg where consolidated backend operations matter and the team can own the surrounding policy. One bill simplifies reconciliation of supplier charges. It does not reconcile access decisions, prove consent, establish an appropriate retention period, or remove the need to review a fallback's assurance.

## Roll out by approving one evidence packet at a time

Start with synthetic fixtures, proceed to consented US/EU destinations, and enable seller traffic only after an authorized reviewer can reconstruct every sampled decision. Keep the previous access policy available for a controlled rollback, and drain or expire outstanding challenges under a documented transition rule so that a policy change does not accidentally revive an old challenge. Increase exposure only after unresolved observations and rejected decisions have been reviewed.

The decision rule is deliberately conservative: select the candidate that passes the required controls and whose remaining application responsibilities the team can operate and audit. If no candidate passes, revise the implementation or the reviewed policy before expanding traffic. Delivery speed breaks ties only after that threshold.

## Sources

References for the independent standards and candidate products below support the review method and identify the contracts to inspect; they are not evidence of completed trials.

- [DMARC domain authentication and policy](https://datatracker.ietf.org/doc/html/rfc7489)
- [Apple Mail Privacy Protection](https://support.apple.com/guide/iphone/use-mail-privacy-protection-iphf084865c7/ios)
- [Twilio Verify documentation](https://www.twilio.com/docs/verify)
- [Amazon SNS documentation](https://docs.aws.amazon.com/sns/latest/dg/welcome.html)
- [SendGrid documentation](https://www.twilio.com/docs/sendgrid)

If this ownership boundary fits the marketplace, start the contract review with the [Infrai documentation index](https://docs.infrai.cc/llms.txt).
