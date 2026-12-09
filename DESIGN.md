# Two-Way Salesforce ↔ Portal Synchronization — Design

**Status:** Finalized (Sections 1–12).  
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
| Reconciliation | **Assume, pending confirmation**, that the Salesforce Record API allows reading/querying changed records after an outage; reconcile **current state only, on a best-effort basis when per-field source edit times are absent**. Record snapshot observations separately from historical user edits and investigate unorderable conflicts. | Without reads, recovery of inbound changes whose webhooks were lost is not guaranteed; without field-order evidence, even reads cannot always justify a merge. |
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

### 2.1 Deployment and call direction

One Node.js/TypeScript codebase, deployed as **two process roles**:

- **API (stateless, horizontally replicable):** serves authenticated portal creates/edits and accepts Salesforce HTTPS webhooks. It validates requests and commits local state/history to Postgres. **Only portal-originated changes that require Salesforce delivery enqueue outbound work** (plus portal creates), in the same transaction as the local edit; losing/no-op portal updates produce no job. Inbound Salesforce events are applied and audited locally **without adding a new outbound job**.
- **Sync worker (one active, one standby):** polls the durable Postgres outbox, rechecks each pending field against current local field timestamps immediately before sending, and calls Salesforce's official Record API over HTTPS. It handles responses/retries and respects a **global 80 requests/s budget** across its Salesforce calls, including retries and any supported reads. The 10-live/70-recovery split and retry allowance are in Section 1.
- **Postgres (shared, private):** the only inter-process coordination channel; holds current records, immutable edit history, durable outbound work, and worker coordination state. **No Kafka, Redis, or synchronous API→worker RPC.** See Section 4 for the stored tables and indexes.

```text
Salesforce CRM --HTTPS webhook--> [public TLS ingress] --> API process(es)
Portal users  --HTTPS requests--> [public TLS ingress] --> API process(es)
                                               |
                                       private SQL connection
                                               v
                              Postgres: records / history / outbox
                                               ^
                                       private SQL connection
                                               |
                                active worker / standby worker
                                               |
                                  HTTPS Record API (OAuth)
                                               v
                                          Salesforce CRM
```

Salesforce **initiates inbound webhooks**; portal users **initiate portal saves**; our **active worker initiates outbound Salesforce requests**. The worker has no public HTTP endpoint. Processes never share in-memory state; the API can restart after a DB commit without losing queued work.

### 2.2 Network and authentication boundary

- **Public network:** terminate TLS at our trusted ingress, enforce HTTPS, authenticate portal sessions, and validate Salesforce webhook authenticity **before accepting or processing event data**. Prefer a verified signature **only if the existing Salesforce sender supports signing**; otherwise use a supported shared bearer token or mutual TLS/client certificate. HTTPS alone and the payload's `changedBy` field are **not** sender authentication.
- **Private network:** restrict Postgres to the API and worker service identities; use separate least-privilege database credentials where practical. The worker's Salesforce credentials (dedicated, exclusive sync user) are server-side secrets, never exposed to portal clients.
- **Open verification:** confirm the actual Salesforce webhook authentication mechanism and key rotation, whether failed deliveries are retried, and whether `occurredAt` represents original edit time rather than delivery time. Do **not** assume any optional Salesforce capability is enabled.

### 2.3 Interfaces (contracts at this boundary)

| Caller → callee | Interface contract | Success / failure rule |
| --- | --- | --- |
| **Salesforce → API** | `POST /webhooks/salesforce` over HTTPS; authenticated payload with `eventId`, `recordId`, `objectType`, `occurredAt`, `changedBy`, and **partial** `changedFields` (including explicit `null` to clear). Only supported objects/fields are accepted. | Return **2xx only after** the change/deduplication decision and immutable history are committed in Postgres; repeated already-committed `eventId` may return 2xx. Reject unauthenticated requests; DB failure returns non-2xx. See Section 5 for invalid-event and retry-response policy. |
| **Portal client → API** | Authenticated `POST /api/customers` or `/api/contacts` to create; `PATCH /api/{objectType}/{id}` with **only explicitly edited fields** to update. Actor comes from server-side authenticated identity; edit time is assigned server-side after row lock. | Return successful local create/save **only after** record, audit, and outbound intent **if required** commit together; indicate Salesforce sync pending **only when an outbox job exists**. Losing edits remain audited; no-ops create no job. Failure rolls back the transaction. |
| **API ↔ Postgres** | Private SQL transactions: locally apply and audit inbound events; atomically apply, audit, and enqueue portal-originated edits. | DB commit is the durability/acknowledgment boundary. No network call to Salesforce in an API request transaction. |
| **Worker ↔ Postgres** | Private SQL: compete for leadership, poll/claim pending outbox work, load latest field state, and persist outcomes/retry state. | Unfinished work remains durable through crashes and leader changes; see Sections 4, 6 and 10 for claim/recovery rules. |
| **Worker → Salesforce** | Authenticated HTTPS **Record API create/update** using the dedicated sync user. Send only fields still eligible under local per-field LWW. Handle success IDs for creates, validation errors, throttling, timeouts, and retries. | All requests, **including retries**, consume the 80 requests/s budget. A remote timeout after success is ambiguous: retries must be safe; support for conditional updates/idempotent creates remains an open question. |
| **Worker → Salesforce (conditional)** | Read/query changed records for post-outage reconciliation, and conditional update capability to prevent stale remote overwrites **only if the Record API supports them**. | These operations are **not guaranteed by the brief** and, if available, must share the Salesforce API budget. See Sections 6, 7, and 10 for the conditional-write and reconciliation rules. |

### 2.4 Active/standby boundary and known limitations

- Run two worker instances but permit **one leader**: acquire a **session-level Postgres advisory lock** on a **dedicated, continuously held DB connection** (not a transaction-scoped lock or a pooled connection that can silently migrate). A standby periodically attempts takeover when the lock is released.
- On loss of the leadership connection, the old worker must stop claiming new jobs and cancel in-flight work where possible. **Advisory-lock failover does not guarantee exactly-once Salesforce calls**: a request already sent may complete after takeover. A new leader must safely recheck/retry ambiguous operations; idempotent create/conditional update support is a P0/P1 interface question.
- The pre-send local timestamp check filters fields **already superseded by a received webhook**, but cannot see a Salesforce edit whose webhook has not yet arrived. Preventing a stale outbound update from overwriting that unseen edit depends on the **unconfirmed conditional-update interface**; rules belong in Sections 6–7.
- A single active worker is an initial simplicity choice, **not** an assurance of capacity: use bounded HTTP concurrency plus rate limiting, and observe queue age/throughput. Postgres remains a deliberate shared dependency and potential bottleneck.

## 3. Subproblems in build order and justified components

Build the correctness contract first, then add persistence and delivery machinery only when the next subproblem requires them. Use a **fake CRM** for automated tests; do not load-test real Salesforce. Steps 1–2 can be tested in isolation, but **portal writes must not be enabled in production until Step 3 makes outbound work durable**.

| Order | Subproblem and risk addressed | Component introduced only when needed | Completion check |
| --- | --- | --- | --- |
| **0 — Validate external contracts (before coding)** | Check documented/available contracts for webhook authentication/retries and `occurredAt`; whether the permitted Salesforce Record API supports **conditional updates**, changed-record **reads/queries**, and safe create retries/external IDs. These determine whether stale-write prevention, outage recovery, and idempotent creates are achievable. **If live client configuration cannot be verified this weekend, mark each capability unconfirmed rather than assuming it works.** | **None.** Capture verified facts, assumptions, and weakened guarantees in a contract matrix; do not invent CDC or Field History Tracking. | A documented contract matrix with P0 gaps and an explicit **production validation gate**; fake-CRM tests prove only our behavior, not the actual Salesforce contract. |
| **1 — Record identity, edit provenance, merging, and history** | Establish local identity and Salesforce-ID mapping; define independently ordered field values, per-field timestamp LWW (Salesforce wins exact millisecond ties), and immutable history of each accepted edit, including losing edits. Define origin metadata needed to recognize outbound echoes, without relying on `changedBy` alone. | **Postgres current-record/field metadata, ID mapping, and immutable history.** No queue or separate service yet. | Different-field edits merge; same-field edits resolve deterministically; two serialized portal saves both retain history. Echo classification is specified here and verified end-to-end in Step 3. |
| **2 — Safe inbound webhook processing** | Authenticate and validate a webhook, deduplicate repeated `eventId`s, retain older events in history without rolling back newer field values, and acknowledge only after a durable commit. | **Processed-events log** plus one **transactional webhook path in the API process**; inbound handling does **not** enqueue outbound work. | Duplicate delivery produces one logical accepted event; out-of-order delivery preserves history and correct current state; DB failure cannot produce a success acknowledgment. |
| **3 — Durable outbound sync and bounded delivery** | Make portal saves and outbound intent atomic; survive process restarts and a six-hour Salesforce outage; bound calls and retries to **80 requests/s**; handle worker failover and ambiguous HTTP outcomes. Recheck local field timestamps just before send, recognizing that this cannot detect unseen Salesforce edits. | **Transactional Postgres outbox** and **one active / one standby sync worker**, elected using a dedicated session-level advisory-lock connection; bounded HTTP concurrency and rate limiting. | A restart loses no committed work; a failed leader can be replaced; test retries, throttling, echo suppression, and the conditional-write limitation with the fake CRM. Start tracking queue age, end-to-end latency, and error rates here. |
| **4 — Cross-system creation and dependencies** | Resolve Customer/Contact identity when either side creates records. A Contact's Salesforce create must wait for its parent Customer's Salesforce ID. A create that succeeds remotely but times out must not be blindly repeated. | **Parent dependency checks and create-result/ID mapping** in the existing worker/outbox; use an idempotent create mechanism **only if Salesforce confirms one**. | Parent-before-child ordering works; duplicate webhook/create attempts do not duplicate records; ambiguous create outcomes are held for investigation/reconciliation if safe retry cannot be proven. |
| **5 — Outage reconciliation and operational safeguards** | After missed webhooks, discover and repair **current-state drift**, without pretending to recover missing intermediate history. Avoid clobbering newer portal edits; respect the same API budget and protect the 30-second live-sync target. | **Reconciliation job using the existing worker/Postgres**, **only if changed-record reads are supported**, plus alerts/runbooks. No new broker or cache. | Simulated outage drains the durable backlog, reconciles supported current-state gaps, and reports missing-history limitations; thresholds and escalation are finalized in Section 11. |

**Cross-cutting acceptance criteria:** Verify duplicates, out-of-order changes, different-field merges, same-field conflicts, echoes, restart/failover, delayed webhooks, and ambiguous outbound responses with deterministic fake-CRM tests. Preserve the boundary between *accepted edit history* and *current field value* throughout. Implementation details of storage, inbound/outbound algorithms, concurrency, and recovery are in Sections 4–10.

## 4. Data we store

**Six tables:** `customers`, `contacts`, `field_audit_history`, `processed_webhooks`, `outbound_outbox`, and `sync_watermarks`. PostgreSQL is the source of truth for **locally observed current state, accepted history, deduplication, and pending delivery**. The schema does not imply that missed Salesforce edits can be reconstructed.

### 4.1 Current records: `customers` and `contacts`

| Table | Columns (suggested PostgreSQL types) | Constraints / purpose |
| --- | --- | --- |
| `customers` | `id UUID`, `salesforce_id VARCHAR(18) NULL`, `name TEXT`, `status TEXT`, `owner TEXT`, `portal_seq BIGINT NOT NULL DEFAULT 0`, `last_portal_edit_at TIMESTAMPTZ NULL`, `created_at TIMESTAMPTZ`, `updated_at TIMESTAMPTZ` | `id` primary key; unique nullable `salesforce_id`. Salesforce-created and portal-created records share the same local ID model. |
| `contacts` | `id UUID`, `salesforce_id VARCHAR(18) NULL`, `customer_id UUID NULL`, `pending_parent_salesforce_id VARCHAR(18) NULL`, `full_name TEXT`, `phone TEXT`, `email TEXT`, `city TEXT`, `owner TEXT`, `portal_seq BIGINT NOT NULL DEFAULT 0`, `last_portal_edit_at TIMESTAMPTZ NULL`, `created_at TIMESTAMPTZ`, `updated_at TIMESTAMPTZ` | `id` primary key; unique nullable `salesforce_id`; `customer_id` references `customers(id)`; exactly one of `customer_id` / `pending_parent_salesforce_id` must be non-NULL. The latter retains an inbound parent reference until resolution; see the creation-dependency step in Section 3 and the rules in Sections 5–7. |

**Per-field metadata columns:** For each syncable value in either table, store `<field>_at TIMESTAMPTZ`, `<field>_source TEXT` (`portal` / `salesforce`), `<field>_portal_seq BIGINT NULL`, and `<field>_salesforce_event_id TEXT NULL` (winning source event ID when Salesforce is the field winner; needed to break same-source millisecond ties deterministically). Apply this convention to `customers.{name,status,owner}` and `contacts.{full_name,phone,email,city,owner,customer_id}`. The `customer_id` field's metadata participates in field-level merging too. A value can be `NULL` while its metadata records an explicit clear; `NULL` metadata indicates not yet observed. Store source-side edit time rather than webhook arrival time as `<field>_at`.

Portal transactions lock the record, increment `portal_seq`, then assign a timestamp using `clock_timestamp()` after the lock. To prevent **portal-to-portal** clock rollback/ties, choose a per-record monotonic effective edit time greater than `last_portal_edit_at` (at millisecond precision), while recording the raw observed time separately in history. Salesforce wins an exact cross-source millisecond tie. This local ordering fix does **not** solve Salesforce/portal clock skew; artificially advanced local times are an acknowledged tradeoff.

**Indexes:** Primary keys on `id`; unique B-tree indexes on `salesforce_id` (Postgres permits multiple `NULL`s); B-tree index on `contacts(customer_id)` for relationship lookup. Add a partial B-tree index for resolving Contacts received ahead of their Customer:

```sql
CREATE INDEX contacts_pending_parent_idx
  ON contacts (pending_parent_salesforce_id, id)
  WHERE pending_parent_salesforce_id IS NOT NULL;
```

No indexes on each field value/timestamp/source by default. Canonical handling of Salesforce 15- versus 18-character IDs remains an interface-validation question.

### 4.2 Immutable field history: `field_audit_history`

**One row per changed field, per accepted edit** (so an event modifying three fields produces three audit rows). Columns:

- Identity/relationship: `audit_id UUID`, `ingested_at TIMESTAMPTZ NOT NULL`, `edit_id UUID NOT NULL` (same logical edit across its field rows); `customer_id UUID NULL REFERENCES customers(id)`; `contact_id UUID NULL REFERENCES contacts(id)`; `CHECK ((customer_id IS NULL) <> (contact_id IS NULL))`.
- What/where: `field_name TEXT NOT NULL`, `previous_local_value JSONB`, `new_value JSONB`, `actor TEXT NOT NULL`, `source TEXT NOT NULL` (`portal` / `salesforce`), `audit_kind TEXT NOT NULL DEFAULT 'edit'` (`edit` / `echo_evidence` / `reconciliation_observation`), `event_at TIMESTAMPTZ NULL` (**required for `edit`; NULL only when a reconciliation observation has no defensible source edit time**), `received_at TIMESTAMPTZ NOT NULL`, `portal_seq BIGINT NULL`. For reconciliation observations, `actor` is a labelled system observer, **not** an invented Salesforce user.
- Provenance/outcome: `webhook_event_id TEXT NULL`, `origin_outbox_id UUID NULL`, `applied_at_ingest BOOLEAN NOT NULL`, `echo_classification TEXT NOT NULL` (`not_echo` / `matched` / `unmatched_sync_user`), `matched_outbox_id UUID NULL`, `investigation_required BOOLEAN NOT NULL DEFAULT FALSE`, `investigation_reason TEXT NULL`.

`previous_local_value` means the value **we observed before applying the event**, not a guaranteed Salesforce historical before-value. `applied_at_ingest` records the decision **at ingestion**, not whether the value is still current. A `reconciliation_observation` captures a remote snapshot/difference, **not a reconstructed historical edit**; if field precedence cannot be justified, leave current state unchanged, use `applied_at_ingest=false`, and flag investigation rather than inventing a source timestamp or actor. Enforce the `audit_kind`/`event_at` nullability rule with a CHECK constraint. Distinct, late losing events are still appended; retransmission of the **same** `eventId` is not appended twice. A matched echo may be recorded as delivery/provenance evidence but must not count as a second independent user edit. Unmatched dedicated-sync-user events are processed under LWW and flagged for investigation, never silently dropped.

**Growth / indexes:** At 5 edits/s and one field/edit, about **157,680,000 rows/year**; multiply by average changed fields/edit. Partition monthly by `ingested_at`. Use composite primary key `(ingested_at, audit_id)` because PostgreSQL partitioned-table unique constraints must include the partition key. Create partial, per-partition B-tree lookup indexes on `(customer_id, ingested_at DESC)` where `customer_id IS NOT NULL`, and separately `(contact_id, ingested_at DESC)` where `contact_id IS NOT NULL`. Query record history by record ID and time range. Do not index every audit attribute or attempt a globally unique `audit_id` on the partitioned table alone. Keep append-only; retention/archive policy and access controls for historical PII are open questions.

### 4.3 Deduplication: `processed_webhooks`

Columns: `event_id TEXT PRIMARY KEY`, `payload_sha256 BYTEA NOT NULL`, `salesforce_record_id VARCHAR(18) NOT NULL`, `object_type TEXT NOT NULL`, `occurred_at TIMESTAMPTZ NOT NULL`, `accepted_at TIMESTAMPTZ NOT NULL`, `outcome TEXT NOT NULL` (`applied` / `stale` / `matched_echo` / `investigate`), `matched_outbox_id UUID NULL`, `mismatch_count BIGINT NOT NULL DEFAULT 0`, `last_mismatch_sha256 BYTEA NULL`, `last_mismatch_at TIMESTAMPTZ NULL`, `last_mismatch_evidence JSONB NULL` (bounded, access-controlled diagnostic copy of the conflicting canonical payload).

Insert the event marker **in the same transaction** as current-state evaluation and audit writes; a duplicate `event_id` is acknowledged without adding history again. If an existing `event_id` carries a different payload hash, durably update its mismatch count/hash/time/evidence in a separate transaction, alert, and acknowledge `200` **only after that anomaly commit**; never treat the conflicting payload as a new edit. These mismatch fields are mutable incident metadata, not changes to the original accepted event or immutable field audit. Keep a **global unique** `event_id` index; do not partition by time or expire markers without a confirmed maximum Salesforce redelivery horizon. At 3 inbound events/s, plan for approximately **94.6 million markers/year** if retention is unbounded.

### 4.4 Durable outbound work: `outbound_outbox`

- Identity/record: `id UUID PRIMARY KEY`, `customer_id UUID NULL REFERENCES customers(id)`, `contact_id UUID NULL REFERENCES contacts(id)`, `CHECK ((customer_id IS NULL) <> (contact_id IS NULL))`, `operation TEXT NOT NULL` (`create` / `update`), `origin_edit_id UUID NOT NULL`, `salesforce_id_at_enqueue VARCHAR(18) NULL`.
- Payload/provenance: `changed_fields JSONB NOT NULL` (**only locally winning** explicit deltas), `field_versions JSONB NOT NULL` (per-field `{eventAt, source, portalSeq}` at enqueue), `record_dispatch_seq BIGINT NOT NULL` (the record's locked `portal_seq` at job creation, strictly increasing for that local record), `payload_sha256 BYTEA NOT NULL`, `created_at TIMESTAMPTZ NOT NULL`. Retain original field versions even when the worker later skips superseded fields. For **updates**, create jobs only when at least one field won portal-side LWW. A valid **portal create** must still enqueue a create operation even if its delta has no optional fields.
- Execution/recovery: `status TEXT NOT NULL DEFAULT 'pending'` (`pending`, `in_flight`, `succeeded`, `skipped`, `failed`, `investigate`); `attempt_count INTEGER NOT NULL DEFAULT 0`, `next_attempt_at TIMESTAMPTZ NULL`, `lease_owner TEXT NULL`, `lease_until TIMESTAMPTZ NULL`, `eligible_at TIMESTAMPTZ NULL`, `last_error TEXT NULL`, `last_http_status INTEGER NULL`, `first_sent_at TIMESTAMPTZ NULL`, `last_sent_at TIMESTAMPTZ NULL`, `last_request_id TEXT NULL`, `salesforce_response_id VARCHAR(18) NULL`, `completed_at TIMESTAMPTZ NULL`, `investigation_reason TEXT NULL`. **On job insertion** set `status='pending'`, `attempt_count=0`, `next_attempt_at=clock_timestamp()`, `eligible_at=next_attempt_at`, and both lease fields NULL **inside the portal transaction**; otherwise the partial due index might never find a newly queued job.
- Per-attempt correlation: `dispatch_attempts JSONB NOT NULL DEFAULT '[]'::jsonb` — an ordered array of bounded attempt objects: `{attemptId, claimToken, sentAt, finishedAt, salesforceRecordId, sentFields, payloadSha256, requestId, httpStatus, outcome, errorCategory}` (nullable when unknown). Persist the exact **field subset actually dispatched** and a send-intent entry **before** the external request; update its outcome after the response under the current claim token. A process crash can leave an attempt outcome unknown. Limit automated retries and move exhausted/ambiguous work to `investigate` rather than growing JSON indefinitely. Store only useful response metadata, protect field values as PII, and retain the evidence through the agreed echo-matching window.

**Status / index rule:** Set `eligible_at = next_attempt_at` for `pending`, `eligible_at = lease_until` for `in_flight`; set it to `NULL` for terminal or `investigate` states. Treat `succeeded`/`skipped` as completed, and `failed`/`investigate` as **unresolved blockers** for later same-record jobs until explicitly resolved (even though they are not automatically due). Claim due work with a short DB transaction, `eligible_at <= clock_timestamp()`, and `FOR UPDATE SKIP LOCKED`. Use one **static partial index** covering both pending jobs and expired leases:

```sql
CREATE INDEX outbound_outbox_due_idx
  ON outbound_outbox (eligible_at, id)
  WHERE status IN ('pending', 'in_flight');
```

Do **not** use `lease_until < now()` inside the index predicate: time-relative membership cannot be maintained that way. Transitions must update `eligible_at` atomically with status/lease. Preserve per-record dispatch order with two partial unique indexes on `(customer_id, record_dispatch_seq)` for Customer jobs and `(contact_id, record_dispatch_seq)` for Contact jobs (each restricted to its non-NULL FK). When claiming, require **no earlier noncompleted job for the same record**; order by `record_dispatch_seq`, never UUID or `eligible_at` alone. Earlier `pending`, `in_flight`, `failed`, or `investigate` jobs block successors on that record, including across leases and failover. This check and claim must be atomic under the outbox row locks. Query plans may need a supporting `(customer_id, record_dispatch_seq)` / `(contact_id, record_dispatch_seq)` index at scale. An expired lease means work can be reclaimed, **not** that a previous Salesforce request definitely failed. Ambiguous create timeouts go to `investigate` (excluded from automatic dispatch) unless a verified safe retry mechanism exists; failed updates follow the retry/conditional-write rules in Sections 6–7. Retain completed operations and send metadata long enough for late echo investigation (retention period remains open).

**Echo evidence, not proof:** Keep the stable `origin_edit_id`/outbox `id`, Salesforce target ID, actor identity of the exclusive sync user, changed-field values/hash, send window, attempts and any request/response IDs Salesforce actually returns. A webhook does **not** promise to echo our outbox ID or request ID. Matching only on `changedBy` plus values/time is not guaranteed unique; if correlation is ambiguous, record `unmatched_sync_user`, apply any LWW-winning fields, flag history, and never enqueue that inbound event outbound.

### 4.5 Reconciliation cursor: `sync_watermarks`

Columns: `scope TEXT PRIMARY KEY` (e.g., `Customer` or `Contact`), `last_completed_source_watermark TIMESTAMPTZ NULL`, `scan_from TIMESTAMPTZ NULL`, `scan_through TIMESTAMPTZ NULL`, `page_cursor TEXT NULL`, `last_started_at TIMESTAMPTZ NULL`, `last_completed_at TIMESTAMPTZ NULL`, `last_error TEXT NULL`, `updated_at TIMESTAMPTZ NOT NULL`. Only advance the completed watermark after the entire changed-record query window has been applied durably; rescan with the assumed overlap window to cover boundary races. **Inactive unless Salesforce read/query support is confirmed.** Current-record reconciliation cannot reproduce intermediate edits lost during the outage.

**Storage invariants:** (1) A portal save commits record + field history + outbound intent **when required** together; no-op updates create no edit/outbox, while losing actual edits retain history but do not enqueue. (2) A webhook commits processed `event_id` + field history + any current-state merge together; never produces outbound intent. (3) No HTTP 2xx webhook acknowledgment or successful portal-save response precedes the relevant Postgres commit. (4) No audit/history deletion without an explicitly approved retention policy. Exact processing sequences are in Sections 5–10. (5) Reconciliation observations are distinguishable from real source edits and never invent an actor or event timestamp.

## 5. Inbound path: webhook to Postgres

**Entry point:** Salesforce calls `POST /webhooks/salesforce` over HTTPS. The API process applies the inbound change **directly to Postgres**; it never creates outbound work or calls Salesforce within the webhook request. A successful HTTP acknowledgment means the event's deduplication decision and audit are durable, **not** that the event necessarily won current-state LWW.

### 5.1 Processing sequence

1. **Authenticate and validate before a transaction.** Verify the sender using the supported webhook signature (against the original request bytes), or the confirmed bearer-token/mTLS fallback. Validate `eventId`, `recordId`, `objectType`, `occurredAt`, `changedBy`, allowed partial `changedFields`, types, and explicit `null` semantics. Normalize Salesforce IDs consistently. Do not trust `changedBy` as proof of sender identity. For a **previously unknown Contact**, a parent Salesforce ID is required to satisfy the Section 4 relationship constraint; see the P0 question below.
2. **Start one Postgres transaction; claim `eventId`.** Insert into `processed_webhooks` using `ON CONFLICT DO NOTHING`. A committed duplicate with an identical **canonical-payload** hash is acknowledged without another audit row; a reused ID with different content is an integrity incident: persist mismatch evidence and alert without reapplying the edit, then return `200` after the anomaly commit (Section 8). Concurrent deliveries of the same ID serialize on its unique constraint. The event marker is never committed separately from state/history.
3. **Serialize parent resolution when needed.** On a Customer creation/first arrival, or a Contact creation/reparent with a known parent Salesforce ID, acquire the **same transaction-scoped, parent-ID-keyed advisory lock** *before* row locks. This closes a race where a Customer could be inserted and finish linking children just before an uncommitted Contact inserts its pending reference. This lock is **distinct** from the worker's session-level leadership lock. Acquire multiple parent keys in sorted order if reparenting requires both; ordinary Contact field edits need no parent-key lock.
4. **Find/create and lock records.** Resolve by unique Salesforce ID. For existing rows, lock with `SELECT ... FOR NO KEY UPDATE`. When both entities are involved, lock **Customer before Contact**; when locking multiple Contacts, use ascending `contacts.id`. A Contact whose parent already exists gets `customer_id`; otherwise insert it immediately with `customer_id = NULL` and `pending_parent_salesforce_id = <parent Salesforce ID>` (exactly one populated). Its fields and history are committed now, so it is visible before the Customer arrives. Apply parent reassignment only if its field-level LWW test wins.
5. **Link waiting Contacts on Customer arrival.** After inserting/updating and locking the Customer, find Contacts where `pending_parent_salesforce_id` matches and `customer_id IS NULL`; lock them in ascending `id`, then set `customer_id` and clear `pending_parent_salesforce_id` **in that Customer transaction**. Recheck the predicate to avoid overwriting a newer relationship. This is **resolution of an already observed relationship**, not a new user edit: do not manufacture a second field-history event or advance its original edit timestamp. A large fan-out may make this transaction too slow; see the limit/open question below.
6. **Classify echoes and merge fields.** Match sync-user webhook fields to outbound operation evidence only when correlation is sufficiently strong. A matched echo does not acquire a fresh logical edit timestamp or create a second independent edit. For an **unmatched** sync-user webhook, evaluate each field normally and flag its audit row for investigation. For other fields, compare Salesforce `occurredAt` with that field's stored effective timestamp; apply only LWW winners (Salesforce wins exact millisecond cross-source ties). Older fields are not applied but are still audited. If the webhook is a full snapshot rather than the assumed delta, do **not** apply omitted/stale fields blindly.
7. **Append field audit and finish.** Insert one immutable `field_audit_history` row per received changed field, including losing changes, with actor, source edit time, ingestion time, previously observed local value, `applied_at_ingest`, and echo/investigation metadata. For matched echoes, retain provenance evidence without counting another independent edit. Set `processed_webhooks.outcome`, commit, **then** return `200`.

### 5.2 Concurrency and failure rules

- **Consistent lock order:** parent-key advisory lock(s), then Customer row(s), then Contact row(s) ordered by local UUID. Do **not** lock a Contact and later acquire its Customer lock. A webhook updating only a Contact's non-relationship fields locks that Contact alone.
- Retry the **entire transaction** after Postgres deadlock `40P01` (or serialization failure `40001`) with bounded jitter. Never acknowledge a rolled-back transaction. Parent linking may wait on another Contact webhook; the shared order prevents a parent↔child lock cycle but does not prevent all possible deadlocks.
- The Customer-arrival lookup uses `contacts_pending_parent_idx` (defined in Section 4) to avoid scanning millions of Contacts for unresolved children.
- If one Customer has a very large number of waiting Contacts, linking all of them in one transaction could breach the **30-second** target and hold locks too long. The default is same-transaction linking as requested; establish a maximum fan-out or switch to bounded follow-up batches if measurements require it.

| Outcome | HTTP response | Meaning |
| --- | --- | --- |
| New valid event committed, including pending-parent Contact or stale LWW loser | `200` | Event and history are durable. |
| Duplicate `eventId` with identical canonical payload | `200` | Previously committed; no second edit. |
| Invalid/missing authentication | `401` / `403` | Do not accept or process. |
| Malformed/unsupported data, including an unknown Contact with no parent reference | `400` / `422` | Cannot safely apply; alert on contract violations. Retry behavior is unconfirmed. |
| Same `eventId`, different canonical payload; anomaly durably saved | `200` | Record mismatch hash/time/evidence and alert; never reapply or add an edit audit row. If anomaly persistence fails, return `503`, not `200`. |
| DB unavailable or transaction retries exhausted | `503` | No acknowledgment; sender retry support is a **P0 external assumption**. |

### 5.3 Open contract questions / limitations

- **P0 — Does every Contact creation (or first-seen Contact) webhook provide its parent Customer's Salesforce ID, even if the Customer webhook has not arrived?** If not, the exactly-one-parent schema cannot insert that Contact without a supported read API, a different schema, or durable deferred-event storage; a `422` alone does **not** guarantee eventual recovery.
- **P0 — Can an update webhook for a previously unknown Contact arrive before its creation event, with no parent ID?** If yes, the same first-seen-Contact gap applies; out-of-order delivery alone cannot be solved by timestamp LWW.
- **P0 — Does Salesforce retry non-2xx webhook deliveries, for which statuses and how long?** We must not claim temporary-failure recovery merely from returning `503`.
- **P1 — What is the largest number of unresolved Contacts for one Customer?** If large, replace the all-in-one linking transaction with bounded linking and revise its visibility target.

**Known limit:** Webhooks that never reach us cannot be audited. Current-state reconciliation is conditional on Salesforce Record API read/query support (Sections 1 and 10). Conflict, echo, and outbound protection rules are in Sections 6–9.

## 6. Outbound path: portal edit to Salesforce Record API

**Boundary:** Portal users call our authenticated HTTPS API; only the **active sync worker** calls Salesforce's HTTPS Record API using the dedicated integration user. The API and worker exchange work **only through Postgres**, not synchronous calls or in-memory messages. Portal success means the local edit and outbound intent committed; **it does not mean Salesforce has accepted the edit**. Inbound Salesforce webhooks never create outbound jobs.

### 6.1 Portal save: atomic local transaction

1. Authenticate the portal user; accept only explicitly changed, allowlisted fields. Take the actor from server-side authentication, not the caller's `editedBy` or clock. A portal create gets an internal UUID immediately; its `salesforce_id` stays NULL until confirmed remotely.
2. Begin a transaction. Follow Section 5's lock order when a parent and child are involved (**Customer before Contact**); lock the edited row with `FOR NO KEY UPDATE`. Increment its `portal_seq`, take `clock_timestamp()` **after** the lock, and apply the agreed monotonic per-record timestamp/tie rule.
3. For each explicitly edited field, **compare the new portal effective edit time with that field's current winning timestamp/source under Section 7 LWW** (including Salesforce's cross-source tie priority). **Only winning fields update current state.** Write immutable history for **both winning and losing actual edits**, with the `applied_at_ingest` outcome. Do not enqueue losing fields. If the submitted value is genuinely unchanged (a no-op), skip it without adding audit or outbound work (Section 12). If any fields win and need remote delivery, **or this is a valid portal create**, insert **one outbox job containing only the winning field values (possibly none for a create)**, their exact `field_versions`, `origin_edit_id`, and `record_dispatch_seq = portal_seq`; initialize its `status='pending'`, `next_attempt_at=clock_timestamp()`, `eligible_at=next_attempt_at`, and NULL lease fields (Section 4). Commit the record, history, and any outbox intent **atomically**. Return `200`/`202` only after commit; say **sync pending only if a job exists**, and report losing fields as locally accepted but not applied.
4. If the transaction fails, no local edit is acknowledged and no outbound intent survives independently. Client retries are an unresolved **portal-save idempotency** question: without a stable client request ID and uniqueness enforcement, a retry after a lost HTTP response may create a second logical edit and audit/outbox entries.

### 6.2 Worker: claim and prepare, without holding a transaction across HTTP

1. Only the elected worker leader (dedicated **session-level** Postgres advisory-lock connection) dispatches. With bounded concurrency, claim due `pending` or lease-expired `in_flight` jobs in short transactions using `FOR UPDATE SKIP LOCKED` and Section 4's `outbound_outbox_due_idx`; set `in_flight`, a new opaque `lease_owner` **claim token**, `lease_until`, and `eligible_at = lease_until` atomically. Avoid head-of-line blocking: deferred or failed jobs do **not** block unrelated records.
2. Enforce **one outbound request in flight per local record**, including across create/update jobs. `record_dispatch_seq` (the locked record's `portal_seq`) is the durable order key; the claim transaction may select a due job only if **no lower-sequence job on the same record remains unresolved** (`pending`, `in_flight`, `failed`, or `investigate`). A later eligible live job cannot overtake an older blocked backlog job on that record. Other records run concurrently. After lease recovery, an old request may still be running remotely; see 6.4 before retrying or unblocking successors.
3. Before dispatch, reload the latest local record and compare each queued `field_versions` entry to the **current field version**. Remove any field superseded by a later webhook or portal edit; if no fields survive an update, mark the job `skipped`. Send **partial field updates only**, never a stale whole-record snapshot. This check reduces stale writes but cannot see a Salesforce edit whose webhook has not arrived, or close the check-to-HTTP race.
4. For a Contact created locally, require its parent Customer to have a confirmed Salesforce ID before sending the Contact create. Otherwise release/defer its job with a later `next_attempt_at`, without occupying a worker slot or blocking unrelated jobs. Refresh the create payload from the latest eligible local fields and map the confirmed parent Salesforce ID. Once a Salesforce ID exists for a record, dispatch subsequent changes as updates; do not create it twice.

### 6.3 Rate budget and HTTP result handling

All Salesforce **Record API calls** (writes, conditional-write reads, retries, reconciliation reads if applicable) share one worker-enforced budget of **at most 80 requests/s**, below the stated 100 requests/s limit. Bound HTTP concurrency and use pacing/token-bucket enforcement; concurrency alone is not a rate limiter. Prioritize live jobs with a **10 requests/s reservation**; allocate **70 requests/s** to recovery work, of which 10% (7 requests/s) is planned retry headroom (63 useful recovery requests/s). This is an allocation assumption, **not** a guarantee if reads, actual retries, or live bursts consume more. Never let reconciliation starve live traffic.

| Salesforce outcome | Worker action |
| --- | --- |
| **2xx create** | Persist returned Salesforce ID on the correct local record; mark job succeeded **atomically**, conditional on the current lease token. Unblock child creates. If the ID conflicts with an existing mapping, investigate, do not guess. |
| **2xx update** | Mark succeeded with response/request metadata using the claim token. Retain original portal edit provenance; the API response does **not** advance the field's logical edit timestamp. |
| **412 precondition failed** | Only if conditional writes **and** reads are confirmed: fetch the latest Salesforce record (budgeted API call), compare with verified source change metadata/known local field versions, and merge defensible newer values locally without manufacturing missing edit history. Drop fields that no longer win; retry only surviving fields using a **fresh** Salesforce precondition. Cap at **3 conditional retries**, then mark `investigate` for review rather than looping indefinitely. |
| **Confirmed non-executed 429 / Retry-After or transient update failure** | Reschedule with bounded exponential backoff + jitter, honoring `Retry-After`; count each attempt against the 80 requests/s budget. Retry a create **only if Salesforce definitively rejected it without creating a record, or a verified idempotent create/upsert/lookup mechanism makes retry safe**. |
| **Ambiguous create 5xx / transport failure / timeout / lost response** | Treat as **unknown remote outcome**, even when the status looks retryable. Mark `investigate`, retaining dispatch attempts; do **not** automatically replay an ordinary POST create. The Salesforce record may already exist. |
| **Definitive validation/authorization failure (other 4xx)** | Mark failed and alert; do not endlessly retry an unchanged request. Credential-wide failures should pause dispatch. |
| **Create known to have succeeded but local DB write fails** | The remote outcome is uncertain to the next worker. Keep the attempted-create evidence; on lease recovery investigate or use a **verified** lookup/idempotent mapping before any further create. |
| **Update timed out / unknown outcome** | Do not assume failure or success. Recheck local versions; if supported, read/conditionally retry. Without safe remote-state verification, flag the risk and avoid a blind stale overwrite. |

**412 limitation:** A read of a **current Salesforce record** does not by itself reveal each field's historical edit time. Thus it cannot always prove whether a returned field is newer than a portal edit. The proposed merge/retry works only for fields whose ordering is supportable from confirmed Salesforce metadata/webhooks; unresolved same-field ordering goes to `investigate` rather than inventing timestamps or overwriting blindly. Conditional updates are assumed to be record-level unless Salesforce confirms finer-grained semantics; they can return `412` after even an unrelated field changes. If **either** conditional writes or reads are unavailable, we explicitly accept that unseen newer Salesforce edits may be overwritten; the local pre-send check alone provides no cross-system guarantee.

### 6.4 Recovery, failover and correctness boundaries

- Every outbox state change after an HTTP attempt must be conditional on the job's **current claim token** (and expected state). A superseded worker may not mark a reclaimed job succeeded or failed. Worker leadership loss stops *new* dispatch; network requests already in flight cannot be remotely cancelled or fenced by Postgres.
- When a standby reclaims an expired lease, it must **first classify the prior attempt's outcome**: an ambiguous create goes to `investigate` (unless a verified idempotent recovery path exists); an ambiguous update is checked against confirmed remote state/conditional-write support, or held for investigation when safe retry cannot be justified. **Do not blindly replay an expired in-flight request.** Use bounded request timeouts and a handoff grace interval; with an old HTTP call still running, Postgres leases/claim tokens alone cannot fence Salesforce or prove strict remote ordering. Later same-record jobs stay blocked until the predecessor is resolved. This is an explicit failover limitation, not an exactly-once guarantee. Keep a bounded worker in-flight count so overlapping leaders do not burst through the Salesforce budget.
- A **retryable pending** job backs off independently; a terminal `failed` or `investigate` job does **not** automatically retry and blocks newer jobs on the same record until explicitly resolved. An unresolved older create/update must never be overtaken. Unrelated records keep moving.
- Persist `attempt_count`, last error/status, request IDs when available, send times, payload hash, `origin_edit_id`, and Salesforce ID in the existing outbox for diagnosing retries and matching subsequent dedicated-sync-user webhook echoes. **Actor + matching field values are not proof of echo identity**; unmatched sync-user webhooks still go through inbound LWW and are flagged (Section 5).

**Contract dependencies / P0 checks:** Verify Salesforce supports conditional Record API writes, reads and a usable revision/precondition token, plus create idempotency/lookup if offered. Until confirmed, the 30-second target is conditional on healthy Salesforce latency/delivery and available API capacity, and we cannot promise protection from **unseen** Salesforce edits. The cross-system conflict and loop rules are in Sections 7 and 9.

## 7. Rule for concurrent edits on the same record

### 7.1 Field-level winner and retained history

Treat **each syncable field independently**. For each accepted edit, compare its **logical edit time** with the current field's stored `<field>_at`; **do not use webhook arrival time, outbox send time, or audit ingestion time** to decide the winner.

- **Salesforce:** use webhook `occurredAt`, assumed to be the source edit time (P0 validation in Section 1).
- **Portal:** lock the record with `FOR NO KEY UPDATE`, increment `portal_seq`, then read `clock_timestamp()` from Postgres. Use an effective millisecond timestamp strictly greater than the record's previous portal effective timestamp (and the sequence as a local tie-break), so a later **serialized portal save** wins even if the database clock moves backward or two saves land in one millisecond. Preserve the observed clock time separately from this effective ordering time. This is a local ordering policy, **not** a cross-system clock fix.
- **Winner:** newer field timestamp wins. For an **exact millisecond tie across sources**, Salesforce wins. An older incoming field does not change current state; it **still produces an immutable audit row**. Different fields do not compete with one another.
- **History:** retain both accepted conflicting edits with source, authenticated/source actor, event time, ingestion time, observed prior local value, and `applied_at_ingest`. This flag says whether an event won **when ingested**, not whether it is still current. Duplicate delivery of one `eventId` is not a new edit; a verified outbound echo is not a second independent edit (Sections 5, 8–9).

**Same-source Salesforce tie:** If two *different* Salesforce events edit the same field at the exact same millisecond, break the tie deterministically using the lexicographically greater canonical `eventId` (stored as the winning field's `<field>_salesforce_event_id`). Preserve both in audit history and flag the tie for investigation. This ensures stable results regardless of delivery order but **does not prove chronological edit order**. **P0 follow-up:** confirm timestamp precision or a real Salesforce source-order token; replace the fallback if a trustworthy one exists.

### 7.2 Simultaneous portal saves

Both valid portal saves succeed, even when they touch the same field. Each transaction locks the row, considers **only fields explicitly changed in its request**, applies per-field LWW before updating current values, retains history for accepted losing edits, and enqueues **only locally winning fields** (Section 6). A later lock holder receives the later portal sequence/effective time.

| Case | Example | Result |
| --- | --- | --- |
| Different fields | User A changes `phone` to `9999`; User B changes `city` to `Noida`. | Both fields survive, regardless of save order; both edits are audited. |
| Same field | User A saves `city=Delhi`, then User B's serialized save sets `city=Noida`. | `Noida` is current; both `Delhi` and `Noida` edits remain in history. |
| Cross-system, delayed webhook | Salesforce changes `city=Delhi` at `10:00:01`; portal changes it to `Noida` at `10:00:02`; Delhi webhook arrives at `10:00:05`. | `Noida` stays current, assuming timestamps are comparable; the older Delhi edit is audited as a losing event. |

Successful portal save means **locally committed**, not that its value will remain current indefinitely or has already reached Salesforce. Do not submit stale full-record forms as field deltas.

### 7.3 Explicit `null` and Contact parent changes

- For nullable fields, **present with `null` means clear the field**; an **omitted key means no edit**. An explicit clear receives a timestamp and audit entry and competes under exactly the same LWW rule as a non-null value. Do not infer a clear from a missing webhook property.
- Treat a Contact's **parent relationship** as one LWW field, but represent it using the two Section 4 columns; never let a losing relationship event overwrite a newer winner.
- **Portal reassignment:** if a portal user moves Contact C from Customer A to a **local Customer B without a Salesforce ID**, set `contacts.customer_id = B.id` immediately (and clear `pending_parent_salesforce_id`); audit the relationship edit. The outbound worker **waits for B's Salesforce ID** before sending the reassignment. Do **not** put a synthetic value into `pending_parent_salesforce_id`.
- **Inbound Salesforce reassignment:** if the winning webhook points to a Salesforce Customer not yet known locally, set `customer_id = NULL` and `pending_parent_salesforce_id = <Salesforce Customer ID>`. Link it later on Customer arrival **without changing the original relationship edit time or creating a new user edit** (Section 5).
- Acquire required **Customer locks in sorted local-ID order, then the Contact lock**, with the parent-ID advisory-lock ordering from Section 5 where relevant. Recheck the Contact's winning relationship version before resolving a pending parent; preserve the invariant that **exactly one** of `customer_id` and `pending_parent_salesforce_id` is populated.
- The current schema **does not support clearing a Contact's parent to NULL with no replacement**. Whether orphan/unparented Contacts are valid is an open domain question; if allowed, revisit Section 4's exactly-one check and inbound validation rather than silently treating `null` as omission.

**Reassignment example:** Contact C is moved by the portal from A to local B at `10:00:02` (B not yet synced). A delayed Salesforce webhook assigning C back to A with `occurredAt=10:00:01` is audited but does not reverse the parent. The worker waits until B has a Salesforce ID before issuing the parent change.

### 7.4 Correctness boundary

**Timestamp LWW is a deterministic policy, not proof of actual human edit order.** Clock skew between Salesforce and Postgres, source timestamp semantics, and artificially monotonic portal timestamps can cause an older real-world edit to win. A locally current portal field can also overwrite an **unseen newer Salesforce edit** when its webhook is delayed; the pre-send local version check cannot detect this. Use the conditional-write/read-and-reconcile path in Section 6 **only if the permitted Salesforce API supports it**; otherwise document the weakened guarantee. Never use an echoed Salesforce delivery timestamp to make our own earlier portal edit newer.

## 8. Rule for duplicate and out-of-order webhooks

### 8.1 Duplicate delivery: one event, one logical edit

1. **Authenticate and validate** the HTTPS webhook as in Section 5. Canonicalize the validated payload before hashing: use a documented stable JSON representation (sorted object keys, consistent timestamp/ID representations, and preserved explicit `null` versus absent fields). Hash all event-defining fields (`eventId`, `recordId`, `objectType`, `occurredAt`, `changedBy`, and `changedFields`); do not hash transport headers. Signature verification, when supported, still uses the **original raw request bytes**, not the canonicalized representation.
2. In the **same Postgres transaction** that applies fields and writes history, `INSERT INTO processed_webhooks ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id`. Only the transaction that inserts the new event processes its fields. The unique index coordinates concurrent deliveries: a second insert waits for the first to commit or abort. If the first rolls back, another delivery can process normally. Under `READ COMMITTED`, examine an existing event in a **subsequent statement** after the conflict, not an assumption that it was visible in the original statement's snapshot.
3. **Same `eventId`, same canonical hash:** return HTTP `200` with no field updates, outbox work, or additional edit-history rows. **Same `eventId`, different hash:** do **not** apply the new payload or create a second edit-history row. Lock the existing `processed_webhooks` row, increment `mismatch_count`, save mismatching hash/time and bounded canonical-payload evidence, commit, then return `200` and trigger an alert. If anomaly persistence fails, return `503`; do not claim durable acceptance. Protect evidence as sensitive customer data. A repeated malformed/mismatched delivery can increment the counter; it never changes the original accepted event.
4. For a **new** `eventId`, commit the deduplication marker, winning/losing field-audit rows, and current-state changes **atomically before returning `200`**. Do not mark an event processed ahead of its history. Inbound webhook handling never inserts an outbound job.

### 8.2 Out-of-order changes: history survives, current values do not regress

- Treat `changedFields` as a **partial delta**. For *each explicitly present field*, compare Salesforce `occurredAt` (assumed original edit time) to the field's current effective timestamp. A newer field value wins; an older one is **recorded in immutable field audit** but cannot replace the current value. Different fields in the same webhook may independently win or lose. An explicit `null` is a field clear; omission is **not** a clear.
- For an exact **Salesforce-versus-portal millisecond tie**, Salesforce wins (Section 7). For an exact **Salesforce-versus-Salesforce millisecond tie** on the same field, choose the lexicographically greater canonical `eventId` regardless of arrival order; keep the current winner's event ID in `<field>_salesforce_event_id` (Section 4). Audit both events and flag the ambiguous same-source tie for investigation. This tie-breaker is *deterministic*, not evidence of which edit occurred later in reality. A matched outbound echo does not receive a new logical edit time or compete as an independent edit.
- If a webhook **updates an unknown Customer before its create webhook**, insert a partial Customer keyed by its unique Salesforce ID, with only observed fields/version metadata; do not invent missing values or audit entries for absent fields. Later create fields fill previously unobserved fields, and each already-known field still follows LWW. If two first-seen webhooks race, use the unique Salesforce ID and row locking/upsert discipline so there is only one local record.
- Apply the same partial-record rule to a **first-seen Contact only when its parent Salesforce Customer ID is available**. Link to an existing Customer or set `pending_parent_salesforce_id` and commit the Contact/history immediately (Sections 4–5). If the webhook omits the required parent reference, the current exactly-one-parent constraint makes immediate insertion impossible: return the Section 5 contract-error response, alert, and keep the **P0 webhook-payload question open**. Do not manufacture a parent or silently acknowledge unpersisted data. Later Customer arrival resolves pending parent links under the Section 5 lock order; a delayed create/reparent event cannot override a newer relationship.

**Example — update before create:** `evt_200` sets Customer `status=Active` at `10:00:05` and arrives first; a create webhook `evt_100` with `name=Acme` and `status=Lead` at `10:00:01` arrives later. Final state is `name=Acme`, `status=Active`; both original changes remain in history (including the older losing `status=Lead`).

### 8.3 Retention, scale, and tests

At the assumed **3 inbound events/s**, expect about **94.6 million** `processed_webhooks` rows/year, excluding duplicate deliveries. Keep its global `event_id` primary key and **do not partition by month** or apply a TTL while the maximum redelivery horizon is unknown; either choice could break exact global deduplication. Monitor table/index growth, autovacuum and storage. A future archival/expiry policy requires a verified sender redelivery bound and an explicit replay strategy. The monthly partitioning of `field_audit_history` is independent of this decision.

**Fake-CRM acceptance cases:** concurrent identical deliveries; concurrent mismatched payloads; transaction rollback then redelivery; older field after newer; mixed winning/losing fields; update-before-create for both entity types; Contact with pending parent; unknown Contact without parent; same-millisecond Salesforce tie in both delivery orders; and duplicate echo delivery. In all cases, count each distinct valid accepted edit once and preserve its history without allowing older values to roll back current fields.

## 9. Rule to prevent synchronization loops

**Two layers:** (1) a hard write-path boundary prevents Salesforce events from causing new Salesforce writes, and (2) best-effort, **per-field** echo classification prevents our own outbound writes from being mistaken for newer independent edits. Echo matching is **not an exactly-once guarantee** without an operation identifier returned in the webhook.

### 9.1 Structural rule — no webhook-to-outbox path

- **Only authenticated portal saves** create `outbound_outbox` entries, atomically with the local record and field-history writes (Section 6).
- **Every authenticated Salesforce webhook**, including one attributed to our dedicated sync user or to Salesforce automation, is handled by the inbound API: deduplicate by `eventId`, apply per-field LWW as appropriate, write audit evidence, and commit (Sections 5 and 8). **Never enqueue that webhook as outbound work.**
- The worker sends **only durable portal-originated outbox jobs**. An inbound webhook may update current state or make a queued field obsolete, but cannot itself trigger another Salesforce call. This is the **hard application-level loop-prevention guarantee**; it does not control Salesforce's own automation or fix stale outbound writes.

### 9.2 Classify echoes per field, not per entire event

After webhook authentication and event-ID deduplication, examine **each explicitly changed field**:

1. **Find plausible sent attempts** only if `changedBy` identifies the **exclusive dedicated sync user**. Match object type, Salesforce record ID, **actual field/value sent** (including explicit `null`), and a bounded send/response window; use request/response IDs **only if Salesforce makes them available for correlation**. Match against *what was actually dispatched*, not merely the originally queued fields (some may have been skipped after a local version recheck). A unique plausible match is **best-effort evidence, not cryptographic proof**.
2. **Matched echo field:** link it to the outbound edit (`origin_edit_id` / `matched_outbox_id`), preserve the **original portal field timestamp and local sequence**, and do not treat the webhook's later `occurredAt` as a new edit or advance the field's ordering version. Record delivery/provenance evidence in the audit without counting a second independent user edit. If the local field has since changed, **do not roll it back**.
3. **Extra or modified field:** if Salesforce automation inserts another field, normalizes a sent value, or otherwise returns a value **different from what we sent**, treat it as a **genuine Salesforce edit**, even when `changedBy` is the sync user. Apply normal per-field timestamp LWW, retain the immutable edit history, and **never enqueue it outbound**.
4. **Unmatched or ambiguous sync-user field:** never silently drop it or assume it is an echo. Process it as a Salesforce edit under LWW, flag the audit row with `echo_classification=unmatched_sync_user` and `investigation_required=true`, and alert for investigation. A genuine sales-user webhook follows ordinary LWW regardless of similarity to an outbound value.

**Mixed-webhook example:** The portal sends Contact `city=Noida`. A webhook from the sync user reports `city=Noida` and `email=updated@example.com`. If the dispatched `city` is uniquely matched, it is echo evidence (original portal time retained); the added `email` is a Salesforce edit (timestamp-tested and audited). If automation instead reports `city=NOIDA`, that changed value is a Salesforce edit, **not** an exact-value echo. No field from either event enters the outbound queue.

### 9.3 Retries, failover, and limits of correlation

- Duplicate **deliveries** with the same `eventId` are handled once by `processed_webhooks` (Section 8). Separate Salesforce events resulting from repeated worker attempts may have different event IDs; correlate each delivery to the **same original logical portal edit**, not a new portal edit.
- Retain outbox records after success and preserve attempt evidence across retries/worker takeover in Section 4’s `dispatch_attempts`: exact dispatched field/value subset, send time/window, attempt/request ID when available, and outcome. It improves correlation but is not proof of echo identity without a webhook-carried operation ID. Do not introduce a new service for this.
- A real user may edit the **same field** near our outbound call. If their webhook arrives, treat it as an independent Salesforce edit, apply LWW, and audit it; **matching value and timing alone must not suppress it**. If its actor/provenance is indistinguishable from an echo, flag the ambiguity rather than asserting certainty.
- **Residual correctness risk:** echo suppression does not protect against a newer Salesforce change whose webhook has not yet arrived, or undo a stale outbound write that has already reached Salesforce. Use the conditional-write/read-and-reconcile path **only if confirmed available** (Section 6); otherwise explicitly accept this limit. Clock skew and `occurredAt` semantics remain Section 7/P0 assumptions.

**Fake-CRM tests:** exact echo; mixed echo plus automation-added field; automation-normalized value; real user edits same field during outbound; ambiguous same-value sync-user event; duplicate echo event ID; multiple attempted sends after worker failover; late echo after a newer portal edit. In every case, no inbound event creates outbound work and no confirmed echo advances its original edit time.

## 10. Six-hour outage: durable backlog, recovery, and arithmetic

### 10.1 During the six-hour Salesforce outage

- **Durable work:** Portal saves continue to commit the record, immutable field history, and **outbound intent for valid creates or LWW-winning updates only**, **in one Postgres transaction**. Jobs stay on disk across API/worker restarts; webhook history is durably accepted when delivery succeeds. Salesforce-originated edits whose webhooks never arrive **cannot be reconstructed as individual historical edits**.
- **One global circuit breaker:** The active worker treats repeated connection failures/5xx as an outage, suspends bulk dispatch, and makes only **low-frequency, jittered health probes** through the same 80 requests/s rate limiter. Honor `429`/`Retry-After`; pause on credential-wide failures until corrected. **Do not rewrite every pending job on each failed probe.** A new leader starts conservatively rather than assuming Salesforce has recovered.
- **Crash safety:** Pending rows remain `pending`; jobs left `in_flight` can be reclaimed after their `lease_until` using `outbound_outbox_due_idx`, a new claim token, and `FOR UPDATE SKIP LOCKED` in short transactions. A lease expiry does not prove the previous Salesforce call failed. Ambiguous creates (including 5xx, uncertain send results, or expired leases with a possibly sent request) go to `investigate`, never an automatic duplicate create unless verified idempotency/lookup is available (Section 6). Do not hold Postgres transactions open during HTTP calls.
- **Database health:** 43,200–216,000 new jobs over six hours is plausible for Postgres, **not a tested capacity guarantee**. Keep transactions short, avoid mass status updates or hot-row scans, monitor outbox/index disk growth, autovacuum lag, dead tuples, connection/lock waits, and free space. Keep terminal job and `dispatch_attempts` retention long enough for echo investigation; avoid unbounded retries/JSON growth.

### 10.2 Recovery scheduling and fairness

1. After a few successful probes, **ramp up gradually** (illustratively 10 → 30 → 60 → 80 requests/s), backing off immediately on throttling/error spikes. The cap is **80 total Salesforce API requests/s**, including outbound writes, retries, reads, reconciliation, and probes; the contractual maximum is 100/s.
2. Use **two logical outbox lanes** over the *existing table*, not two new queues: newer portal work created after a recorded recovery cutoff (**live**) and pre-recovery work (**backlog**). Persist/reconstruct the cutoff across leader failover; prioritize live work while giving backlog a nonzero allocation. The existing due index finds eligible work; verify the query plan for efficient live selection at 216,000 pending rows, and add a targeted index only if needed. Work on different records proceeds concurrently; on one record, respect `record_dispatch_seq` and create dependencies even if it means a **live** job waits behind an older backlog job (Sections 4 and 6).
3. Start with a **dynamic, work-conserving** budget: **10 requests/s live**, **60 backlog (including its retries)**, **10 reconciliation reads**. Any unused allocation can be borrowed; if live traffic needs more than 10/s for retries or bursts, **borrow from backlog first**, then reconciliation to protect the 30-second target. Backlog may finish later. The 10/s live slice alone has *no* headroom at the assumed 10 outbound edits/s peak. **A live edit behind an unresolved older job or `investigate` state on the same record may miss 30 seconds even with spare API capacity**; alert on it rather than bypassing ordering. Source delivery/API latency can also violate the SLO.
4. Before each outbound send, compare queued field versions against current local winners; **skip only superseded fields**, retain their original audit history, and preserve per-record send ordering. Failed/blocked jobs back off independently with exponential backoff + jitter (and `Retry-After` where supplied); an unresolved parent/create blocks its **own dependent record**, not unrelated work. Use current claim tokens to prevent a stale leader from finalizing reclaimed jobs; remote calls themselves cannot be fenced perfectly.

### 10.3 Inbound current-state reconciliation — conditional on read/query support

- Start a changed-record reconciliation **early in recovery**, alongside outbound drain, **only if** Salesforce provides a usable read/query interface, a source-side change watermark, and pagination. Persist a scan window, cursor, and completed watermark in `sync_watermarks`; rescan a **five-minute overlap** at window boundaries, and advance the completed watermark **only after all pages and merges commit**. If the API lacks safe snapshot/pagination semantics, the overlap is a best-effort mitigation, not proof of completeness.
- Read the Salesforce **current state**, find missing or drifted records, and merge only fields whose precedence can be justified by available metadata or accepted events. This is **best-effort state repair**: a snapshot **does not reveal intermediate lost edits or necessarily each field's edit timestamp**. Record discrepancies as distinct `reconciliation_observation` entries in `field_audit_history`, with an actual observation time and **NULL `event_at` when the original edit time is unknown**; this is evidence of observed state, **not an invented source edit**. Apply only demonstrably ordered fields and preserve their justified provenance; otherwise leave local current state untouched, flag investigation, and never invent a user actor/timestamp or overwrite newer portal values. Reconciliation does **not** create portal-origin outbound work; existing outbound jobs are independently checked before send.
- Give reconciliation its initial **10 requests/s** allocation and count every read/page toward the 80/s ceiling. Starting it early reduces stale-state exposure but cannot eliminate unseen-edit races without confirmed **conditional Salesforce writes** (Sections 6–7). If reads/queries are unavailable, mark reconciliation unavailable and alert: the design cannot guarantee recovery of missed inbound current state. The total scan duration cannot be calculated without the number of changed records and API page size.

### 10.4 Backlog arithmetic (steady-state estimates)

Assume one Salesforce **write request per queued outbound edit**, no coalescing/skips, full allocated throughput after ramp-up, and **10% of the backlog lane reserved for retries**. The numbers exclude ramp-up delay, conditional-read overhead beyond allocated budgets, and extra Salesforce throttling; they are estimates rather than a promised catch-up SLO.

| Six-hour scenario | Queued outbound edits | Section 1 baseline: no reconciliation (`70 × 0.9 = 63` useful writes/s) | Recovery with reads (`60 × 0.9 = 54` useful writes/s) |
| --- | ---: | ---: | ---: |
| Average: 2 outbound edits/s | `2 × 21,600 = 43,200` | `43,200 ÷ 63 ÷ 60 = 11.4 min` | **`43,200 ÷ 54 ÷ 60 = 13.3 min`** |
| Sustained peak: 10 outbound edits/s | `10 × 21,600 = 216,000` | `216,000 ÷ 63 ÷ 60 = 57.1 min` | **`216,000 ÷ 54 ÷ 60 = 66.7 min`** |

The **11.4/57.1-minute** Section 1 estimates remain the **no-reconciliation baseline**. Actual drain time grows if live work borrows bandwidth, ramp-up is slow, retries exceed the 10% allowance, or reads/conditional updates consume write capacity; it may shrink if older edits are superseded and safely skipped. Reconciliation scanning time is **separate** and is not guaranteed by these figures.


## 11. Three operational metrics and escalation thresholds

Use exactly **three primary alerting metrics**. Measure from committed portal edit / actual Salesforce attempts, not just from the next worker poll. Thresholds below are initial operating values to validate against real traffic and incident noise.

| Primary metric | Definition | Warning | Page / escalate |
| --- | --- | --- | --- |
| **1. Oldest unsynced live portal edit age** | Seconds since the earliest live portal edit committed locally but has **not** reached a durable Salesforce success outcome; include `pending`, `in_flight`, retry/backoff, expired-lease, unresolved `failed`, and `investigate` work. Exclude edits proven superseded with no remaining fields to send. During recovery, measure the **live lane** separately from pre-outage backlog (Section 10), including live jobs blocked by earlier same-record work. | **≥10 seconds** | **≥25 seconds**, immediately; investigate before the **30-second** visibility target is breached. |
| **2. Salesforce API failure / throttling rate** | Over attempted Salesforce requests, count `429`, `5xx`, network failures and timeouts. Include writes, retries, reads and probes; inspect 80 requests/s budget use as supporting context. | **>1% over 5 minutes** | **>5% for 2 minutes**, or **circuit breaker opens** (immediate page). |
| **3. Unresolved integrity investigations** | Number of unresolved **distinct incidents**, including ambiguous create outcomes, unmatched sync-user webhooks, conflicting duplicate-event payload hashes, and blocked dependent updates. Also track newly opened incidents over a rolling 5-minute window. | **First new incident** | **≥3 new incidents in 5 minutes**, **any dependent update blocked ≥20 seconds**, or **any duplicate `eventId` with a changed payload hash** (immediate page for possible integrity corruption). |

**Alert interpretation and response:**

- **Metric 1:** Use original local commit time, **not** `next_attempt_at` or lease start, so retries do not reset age. Include unresolved **terminal `failed` jobs** as well as `investigate`, because a failed edit must not silently disappear from SLO monitoring; suppress only jobs proven fully superseded/skipped or explicitly resolved. A Salesforce API success is the best available outbound completion signal, **not proof that a user can already see the change**. The 30-second requirement applies when both systems are healthy; an acknowledged outage changes recovery expectations, not the underlying measurement.
- **Metric 2:** Do **not** page for operating near the internal **80 requests/s** budget by itself; that is expected during drain. Throttle the worker and honor `Retry-After`. Use a minimum sample of **20 attempted requests** for percentage-based warnings/pages, while still paging immediately if the circuit breaker opens. A confirmed six-hour outage remains an incident, not an alert to suppress silently.
- **Metric 3:** Deduplicate investigation alerts by underlying record/event/outbox operation so repeated retries do not count as new incidents. Preserve evidence and identify the blocked record dependency; do not automatically replay ambiguous creates.

**Visibility gaps and supporting diagnostics (not extra core metrics):**

- **Silent inbound webhook loss:** these three metrics cannot prove Salesforce is still delivering every event. Watch inbound event rate / time since last webhook for suspicious silence (e.g., **2 minutes during normally active periods**) as a **heuristic**, not a guaranteed outage detector. If Salesforce read/query support is confirmed, also inspect reconciliation watermark lag and drift. Without reads or a source heartbeat, **silent inbound loss cannot be reliably detected** (P0 dependency).
- **Postgres bottlenecks:** inspect transaction and webhook commit latency, connection-pool waits, lock/deadlock retries, outbox claim latency, disk free space, and autovacuum/dead tuples when the primary metrics deteriorate. These are diagnosis signals, **not a fourth paging metric**.

## 12. Explicit exclusions from this weekend's work

The weekend milestone focuses on a **correct, testable two-way sync engine** for Customer and Contact creates/updates, not a production-ready Salesforce deployment. The following are deliberately **out of scope**:

| Excluded work | Boundary / what stays in scope |
| --- | --- |
| **Record deletes** (either side) | Implement creates and updates only. No deletion propagation, tombstones, or restore workflow. |
| **Salesforce login screens, portal UI, and conflict-warning banners** | No visual workflow. **Authentication and actor verification remain mandatory** on portal and webhook APIs; the portal actor comes from trusted server-side identity. Conflicts follow the agreed per-field LWW policy and retain history, without a user-facing warning. |
| **Multi-region deployment and production deployment hardening** | No cross-region replication, disaster-recovery orchestration, production scaling certification, or full rollout plan. **Single-active/standby worker failover, durable leases, process-restart recovery, and retry safety remain in scope.** |
| **Real-Salesforce load tests or production integration** | Use a **fake Salesforce HTTPS/Record API server** for automated tests and failure injection; do not run performance tests against the client's Salesforce. Document the P0 Salesforce contract questions (signature/auth method, `occurredAt`, conditional updates, reads, retries, and identity/correlation). **Step 0 (Section 3) validates what can be checked from the contract/documentation this weekend, but production use still requires checking the actual client Salesforce configuration and delivery behavior. Fake-CRM behavior is not proof of real Salesforce support.** |
| **Kafka, Redis, Salesforce CDC, Field History Tracking** | Keep the one-codebase/two-process/one-Postgres architecture. Do not assume replayable Salesforce change history. Missed intermediate edits during a webhook outage remain an explicit limitation. |
| **Initial import of all 5 million records** | No bulk backfill or live cutover implementation. **Seed representative Customers, Contacts, identifier mappings, and parent dependencies** for meaningful tests. Initial-import ordering/cutover remains a follow-up question. |
| **Automated audit archival or deletion policies** | Keep append-only audit writes and **working monthly audit partition creation**; exclude automated cold-storage export/retention cleanup. Global event-ID deduplication must not be weakened by an unverified TTL. |
| **Client request idempotency keys for portal saves** | Do not build a client-idempotency-key protocol. **Skip unchanged/no-op portal field saves** to avoid unnecessary audit rows and outbound jobs. A genuinely repeated changed request may still need later product-level idempotency support. |
| **Automatic duplicate cleanup or uncertain-create resolution** | Preserve `investigate` for ambiguous create timeouts; supply enough evidence for **manual investigation/recovery**, not blind retry or automated record merging. |
| **Automatic overwrites for unresolvable reconciliation conflicts** | Reconcile only values whose precedence is justified; otherwise preserve evidence and flag for investigation. Do not invent per-field Salesforce edit times from a current-record snapshot. |
| **PagerDuty, Slack, or other external alert integrations** | Emit/record the three core metrics and specify warning/page thresholds in Section 11; wiring to an external incident platform is deferred. |

**Still required for the weekend milestone:** an end-to-end fake-CRM test path for portal save → durable outbox → Salesforce API, and Salesforce webhook → deduplication/LWW → Postgres audit. Cover duplicate and mismatched event IDs, out-of-order delivery, update-before-create, missing parent and later linking, explicit `null`, concurrent same/different-field edits, Salesforce echoes and automation-added fields, throttling/`412`/timeouts, ambiguous creates, worker crash/failover, and six-hour outage/backlog recovery with the stated 80 requests/s budget. Verify that an acknowledged webhook and a successful portal save have durable history, and that incoming webhooks **never** enqueue outbound work.

**Delivery caveat:** The design can demonstrate these rules against a fake CRM, but is **not production-certified** until Salesforce API capabilities and webhook delivery/authentication contracts are confirmed. Without confirmed reads or historical replay, it cannot guarantee recovery of every missed inbound event or intermediate edit.
