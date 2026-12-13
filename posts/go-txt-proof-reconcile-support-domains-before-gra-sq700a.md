# Go TXT Proof: Reconcile Support Domains Before Granting SaaS Workspace Access

The bill for domain-verified workspace access includes DNS observations, reconciliation work, approval handling, and retained evidence. In a customer-support SaaS moving zones off a registrar-specific API, the quantity to establish first is how much duplicated evidence each membership decision retains. A proposed design that copies the same observation into 3 decision records retains 3 payload copies; storing 1 observation and 3 references reduces that component to 1 copy. This is arithmetic for the design, not a measured production saving. Approval labor may still dominate the total bill.

Short answer: use TXT proof as an input to domain-control verification, reconcile intended records with published evidence during the zone migration, and permit auto-join only when the workspace's admission policy separately authorizes it. Use manual approval for unresolved associations or exceptions. Domain control alone should never be treated as permission to read support conversations.

The architectural question is how little evidence can be retained while still explaining a consequential admission decision. That leads to a deliberately narrower record than a permanent archive of every DNS response: preserve the evidence used, its interpretation, and the authorization transition. The worked Go design below specifies this boundary; it does not assume a registrar exposes any particular API.

## Should TXT domain proof permit automatic workspace access?

A support workspace contains conversations whose readership is an authorization decision. For this design, distinguish three assertions: a workspace requested a domain association, an observer found the expected TXT proof, and an admission policy allowed a particular authenticated applicant to become a member. Each assertion needs its own evidence. Collapsing them into a single `verified` flag would make a later investigation unable to tell whether DNS control or membership authority justified access.

Proof has limits.

RFC 7489 specifies DMARC, including DNS TXT publication of domain policy for email authentication. It provides a useful boundary: an email policy record has a defined protocol meaning. It does not specify a SaaS workspace admission protocol, establish an applicant's employment, or authorize access to support conversations. A workspace challenge therefore needs an application-defined purpose and binding; the presence of an unrelated email policy record cannot satisfy it. Nor should this application claim that its TXT challenge proves regulatory compliance. Applicable retention obligations and access controls require their own assessment.

The proposed policy makes automatic admission conditional on an unambiguous workspace association, accepted challenge evidence, an independently authenticated applicant with an accepted domain relationship, and an enabled admission rule. Manual approval handles cases where that rule requires human judgment. An approver cannot convert a mismatched challenge into valid DNS evidence; resolving that mismatch is a separate workflow.

## Reconcile intent before carrying evidence across a zone migration

Consider a proposed migration fixture for `help.example.com`, associated with a support workspace called `support-operations`. The desired configuration contains the application's expected challenge, while the observer records what it actually found and when. These are example identifiers, not a public service or a prescribed DNS record format. A registrar API acknowledging a configuration request should advance the configuration workflow; in this design, only an accepted observation can advance the proof workflow.

That separation matters when the control plane changes. Reusing an old success flag after replacing the zone-management adapter would conceal whether the proof was observed under the current association, while replacing every observation with the latest result would destroy the evidence behind an earlier grant. The proposed reconciler instead compares the desired association and challenge version with a separately recorded observation. It records a discrepancy without rewriting the history of decisions already made.

Hold new grants.

The admission policy should define what happens when observations become stale or disagree: pause automatic admission, collect fresh evidence, and route unresolved cases to the designated owner. Existing members require a separate review policy; silently deleting them as a side effect of a DNS check would mix membership lifecycle management with verification. This distinction preserves auditability without claiming an exactly-once property for an external DNS observation.

Migration tests should exercise a configuration acknowledgment followed by mismatched evidence, a repeated observation, an association transferred between workspaces, and an applicant arriving while the migration is pending. These are proposed test cases. Their purpose is to expose drift between intent and published records before that drift becomes a permission grant.

## A Go decision boundary that preserves uncertainty

The following Go function models the decision after evidence collection. Its booleans represent validated inputs from separate components; they are not a TXT parser, an identity verifier, or a complete authorization service. In particular, `ProofCurrent` must come from an explicit evidence-age policy, and `ApplicantEligible` must come from the identity and membership rules.

```go
package admission

type Decision string

const (
	Hold   Decision = "hold"
	Review Decision = "review"
	Grant  Decision = "grant"
)

type Evidence struct {
	AssociationUnambiguous bool
	ChallengeMatches       bool
	ProofCurrent           bool
	ApplicantEligible      bool
	AutoJoinEnabled        bool
}

func Evaluate(e Evidence) Decision {
	if !e.AssociationUnambiguous || !e.ChallengeMatches || !e.ProofCurrent {
		return Hold
	}
	if !e.ApplicantEligible || !e.AutoJoinEnabled {
		return Review
	}
	return Grant
}
```

`Review` means that no automatic grant is authorized. A human review still has to enforce the applicable eligibility requirements. `Hold` means that the proof prerequisites are unresolved, even if someone wants to approve the applicant immediately.

The exactly-once mindset belongs at the durable state transition: define an idempotency key for the logical admission request, enforce uniqueness in the membership store, and commit the grant with its audit event in one transaction where that store supports it. Repeated delivery should return the existing outcome. A policy revision or a newly accepted proof creates a new evaluation context, rather than allowing an unrelated earlier denial to suppress all future requests. This is a proposed transactional contract, not a claim that external checks execute exactly once.

## Retain the decision trail and measure the missing evidence

Deduplicating observation payloads moves the duplicated-storage term identified at the start, but it introduces a dependency: a decision reference is useful only while its evidence remains available and interpretable. The trade-off is reduced duplication at the cost of depending on shared evidence retention. This approach is not suitable for an investigation that requires reconstructing every discarded response. Preserve the association identifier, challenge version, observation identifier, observed result, evaluation time, policy version, actor, and decision reason with appropriate access controls. Keep enough interpretation context to explain a decision after a parser or policy changes. A digest alone cannot reconstruct a deleted response.

Operationally, measure pending associations, unresolved mismatches, evidence age, approval queue age, and repeated requests that resolve to an existing membership. These are proposed signals, not benchmark results. They distinguish a zone migration that is progressing from an admission queue that is merely growing, and they give the support team a reason it can act on without exposing raw verification material to every operator.

There is a team cost as well: a generic DNS observation boundary reduces coupling to the outgoing registrar API, but the application team owns normalization, policy interpretation, and the explanation shown to an approver. Deployment should therefore exercise the new observer against the migration fixtures before enabling its evidence for automatic grants. Any comparison period needs an explicit end, because retaining two complete evidence streams indefinitely defeats the minimization objective.

The proposed retention policy deliberately stops keeping unrelated DNS answers and repeated full payload copies, while preserving the evidence actually cited by an admission decision for a separately approved retention period. After that period, deleting raw evidence reduces storage and exposure but limits retrospective diagnosis: investigators may be able to establish which policy granted access without reconstructing the original observation. That is the cost to accept explicitly. Neither a convenient TTL nor a domain-control check establishes a legal retention schedule.

## References

RFC 7489 supplies the email-policy and TXT-publication context used here. The admission states, retention choices, example identifiers, and Go boundary are proposed application design, rather than requirements attributed to that RFC.

## Further reading

- RFC 7489 — Domain-based Message Authentication, Reporting, and Conformance (DMARC): https://datatracker.ietf.org/doc/html/rfc7489
