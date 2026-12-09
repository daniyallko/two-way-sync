# Two-Way Salesforce ↔ Portal Synchronization — Design

**Status:** Draft for review. Only Section 1 is developed; Sections 2–12 are intentionally TBD.  
**Scope:** Customers and Contacts (~5 million current records); Salesforce ↔ portal (PostgreSQL).  
**Decision policy:** Do not introduce CDC, Field History Tracking, Kafka, or Redis without a demonstrated requirement. Do not claim guarantees the provided interfaces cannot support.

## 1. Assumptions and questions to ask before locking the design

### 1.1 Working assumptions

| Area | Assumption | If false, what changes? |
| --- | --- | --- |
| Record volume | ~5 million Customer and Contact records combined. | Re-estimate storage, initial import, and reconciliation capacity. |
| Edit traffic | **5 edits/s average**: 3 Salesforce→portal, 2 portal→Salesforce. | Recompute audit growth, worker demand, and outage backlog. |
| Peak traffic | **25 edits/s sustained peak** (provisionally up to one hour); assume 15 inbound and **10 outbound edits/s**. | Recompute peak headroom and worst-case recovery time. |
| Quiet hour | **1 edit/s total** (provisional; 40% outbound). | Update low-traffic capacity and workload model. |
| Salesforce limit | 100 Salesforce record-API requests/s **including retries**; inbound webhooks are exempt. | Rework API budgeting and catch-up calculations. |
| Operating budget | Cap our Salesforce calls at **80 requests/s**; reserve **10 requests/s for live outbound traffic** and **70 requests/s for recovery**, including its retries. | Recompute catch-up; make the split elastic if live traffic exceeds its reserved capacity. |
| Retry allowance | Reserve **10% of the 70 requests/s recovery budget**, i.e. 7 requests/s, for retries; **63 requests/s useful recovery throughput**. | Recovery time rises if actual retry usage exceeds 10%. |
| Webhook shape | `changedFields` is a **partial field delta**; omitted means unchanged, explicit `null` means clear. | For full snapshots, compute field diffs against an appropriate prior version; never overwrite unrelated fields from an old snapshot. |
| History guarantee | Keep immutable history for **every valid inbound event durably accepted and acknowledged**, and every successful portal edit, including losing/conflicting edits. Return HTTP 2xx for a webhook **only after its Postgres transaction commits**. | Without durable acknowledgment, crashes can silently lose accepted history. |
| Missing webhooks | Webhooks may be lost permanently during outages. With only webhooks and current-record reads, we **cannot guarantee recovery of missed intermediate edits**. | A source-provided replayable history mechanism would be necessary to offer that guarantee. |
| Reconciliation | **Assume, pending confirmation**, that the Salesforce Record API allows reading/querying changed records after an outage; reconcile **current state only**. | Without reads, recovery of inbound changes whose webhooks were lost is not guaranteed. |
| Conflict policy | **Per-field last-write-wins (LWW)** using Salesforce `occurredAt` and portal-assigned edit time; Salesforce wins an **exact millisecond tie**. Different-field edits are merged. | If timestamps cannot represent source edit times consistently, the policy is deterministic but may not reflect real edit order. |
| Portal edit ordering | Obtain a Postgres row lock before assigning portal edit time using `clock_timestamp()` (not transaction-start `now()`). Use a **per-record local sequence/monotonic tie-break** so later serialized portal edits win even with equal timestamps or a clock adjustment. | Without serialization/monotonic ordering, later portal saves could lose unexpectedly. |
| Concurrent portal saves | Both valid saves succeed. For different fields, preserve both; for the same field, the **later serialized portal save wins**, and both are retained in history. | If the product requires informing users about overwritten values, add conflict notification/UX later. |
| Portal edit payload | The portal submits **only explicitly changed fields**; actor comes from authenticated server-side identity and edit timestamp from Postgres after locking, **not** from browser-supplied time or `editedBy`. | Full stale forms can overwrite unrelated concurrent changes. |
| Echo handling | Assume an **exclusive dedicated Salesforce sync user** for our API writes; classify webhook echoes using that identity **and a match to an outbound operation**, not identity alone. | Without reliable matching, echoes can be re-counted as edits or legitimate edits incorrectly discarded. |
| Field scope | The `city` field belongs **only to Contact**, per the enumerated fields; the narrative's Customer billing-city example is a discrepancy. | If billing city is a Customer field, revise field scope, tests, and conflict granularity. |
| Infrastructure | Start with **Postgres alone** for durability, audit history, pending outbound work, and worker coordination; no Kafka/Redis initially. | Add a broker/cache only if measured throughput or independent delivery/replay requirements justify it. |
| Outage | Salesforce API may be unreachable for **6 hours**; unsent outbound work survives our process restarts. The **30-second visibility target applies only while both systems are up**. | Longer outages or a recovery-time SLO require a different capacity analysis. |
| Change scope | Creates and updates on both sides; deletes, login screens, UI, second region, and real-Salesforce load tests are out of scope. | Scope growth changes identity mapping, recovery, and acceptance tests. |

### 1.2 Open questions (with design impact)

| Priority | Question to ask | If answered differently, what changes? |
| --- | --- | --- |
| **P0** | **Can Salesforce provide historical intermediate edits missed during an outage, using only the permitted interfaces?** | If no, complete cross-outage audit history is impossible; document the gap, while retaining all durably received changes. |
| **P0** | **Does the Salesforce Record API support reads/queries for records changed since a timestamp, with reliable pagination and a usable source-side change watermark?** | If no, cannot guarantee reconstruction even of current Salesforce state after permanently lost webhooks. |
| **P0** | **Is webhook `occurredAt` the original persisted edit time, rather than webhook creation/delivery/retry time? What is its precision?** | If not an edit timestamp, cross-system timestamp LWW cannot claim to reflect edit order; define a degraded policy. |
| **P0** | **Can outbound Salesforce writes use conditional updates or another stale-write guard?** | If no, a delayed portal write may overwrite a newer Salesforce field despite our local LWW result; guarantee needs weakening or compensating reconciliation. |
| **P0** | **Is `changedBy` reliable, and can the dedicated Salesforce sync user be exclusive to this integration? Can we match echoes unambiguously to outbound operations?** | If not, echo suppression cannot safely rely on user identity and may cause loops or suppress legitimate changes. |
| **P0** | **What is the intended semantics of simultaneous edits across systems given clock skew? Is approximate timestamp LWW acceptable?** | If no, exact last-human-edit ordering requires stronger cross-system ordering/version information not in the brief. |
| **P0** | **Is `city` truly Contact-only, or should Customer also have `billingCity`?** | Changes domain field mapping and which conflicts are independent. |
| **P0** | **What are the ID/mapping rules for records created on both sides, and how are Contact→Customer links represented before both records exist remotely?** | May require create dependencies, mapping/recovery rules, and deduplication decisions. |
| **P1** | **Are webhooks delta-only or full snapshots; do they include changed-to-null, event identity, and a stable source revision?** | Full snapshots require safe diffing; missing IDs/revisions weaken deduplication and ordering. |
| **P1** | **What happens when Salesforce rejects, accepts-then-times-out, or throttles an outbound create/update? Is an idempotency key or external ID supported?** | Determines safe retries and duplicate-create prevention. |
| **P1** | **What is the exact 30-second SLO start point: source commit or webhook receipt? What delivery/API latency is guaranteed?** | A source-commit guarantee is impossible when delivery itself exceeds 30 seconds. |
| **P1** | **How is the initial 5-million-record baseline imported while live edits continue?** | Requires a cutover/high-watermark strategy to avoid gaps and stale overwrite. |
| **P1** | **Does the 100 requests/s Salesforce cap belong exclusively to this integration? Are query/read calls charged to the same budget?** | Shared consumers and reconciliation reads reduce outbound/recovery capacity. |
| **P1** | **Are 25 edits/s peak and 1 edit/s quiet-hour assumptions realistic, and how long do peaks last?** | Changes queue capacity, API headroom, and time-to-drain. |
| **P1** | **Can an external integration user change records outside this service, or can Salesforce automation modify a field after our API write?** | Echo attribution and effective final values need more than `changedBy` alone. |
| **P1** | **What timestamp precision, clock synchronization, and maximum clock skew can both systems support?** | Changes frequency of ties and likelihood that wall-clock LWW picks a non-chronological winner. |

### 1.3 Six-hour outage arithmetic (assumption-level estimate)

Assumptions: every outbound edit requires **one** Salesforce API request; all edits during outage remain queued; no coalescing; 10% of recovery **request capacity** is reserved for retries; the live reservation is not used for backlog in this estimate. These are capacity estimates, **not guaranteed SLAs**.

- **Average outbound load:** `2 edits/s × 6 × 60 × 60 = 43,200 queued edits`.
- **Peak outbound load:** `10 edits/s × 6 × 60 × 60 = 216,000 queued edits` (assumes peak persists throughout the full six hours, a stricter stress case than the one-hour peak above).
- **Salesforce API operating budget:** `80 requests/s = 10 live + 70 recovery`.
- **Retry allocation:** `70 × 10% = 7 requests/s`, leaving `70 − 7 = 63 successful recovery edits/s`.
- **Average recovery:** `43,200 ÷ 63 ÷ 60 = 11.43 minutes` (**~11.4 min**).
- **Peak recovery:** `216,000 ÷ 63 ÷ 60 = 57.14 minutes` (**~57.1 min**).

**Important headroom caveat:** The 10 requests/s live reservation exactly equals assumed **peak outbound** edit volume before live retries, extra reads, or bursts. Live work must take priority and be allowed to borrow from the 70 requests/s recovery allocation (which lengthens catch-up), or the live reservation must be raised. Thus 11.4/57.1 minutes assume the specified steady split; they are not guarantees under higher retry rates, live load, reconciliation reads, or throttling.

**Inbound outage caveat:** The calculations above cover **outbound** queued writes only. Salesforce-originated webhooks permanently lost during an outage cannot be counted in that backlog. Current-state reconciliation is conditional on Salesforce supporting a changed-record query, and it cannot recreate missed intermediate edit history.

## 2. Systems, who calls whom, network boundary, and interfaces

TBD.

## 3. Subproblems in build order and justified components

TBD.

## 4. Data we store

TBD.

## 5. Inbound path: webhook to Postgres

TBD.

## 6. Outbound path: portal edit to Salesforce Record API

TBD.

## 7. Rule for concurrent edits on the same record

TBD.

## 8. Rule for duplicate and out-of-order webhooks

TBD.

## 9. Rule to prevent synchronization loops

TBD.

## 10. Six-hour outage: durable backlog, recovery, and arithmetic

TBD. (Baseline arithmetic is recorded in Section 1; operational design belongs here.)

## 11. Three operational metrics and escalation thresholds

TBD.

## 12. Explicit exclusions from this weekend's work

TBD.
