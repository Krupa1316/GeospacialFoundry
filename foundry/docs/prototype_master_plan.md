# Foundry Prototype Master Plan

## 1) Main Objective (North Star)
Build a **governance-first self-extending ontology engine** for dynamic geospatial-temporal data streams that can:
- infer schema changes from incoming data,
- justify every change with evidence and confidence,
- validate changes before activation,
- quarantine ambiguous updates safely,
- and reverse bad changes through auditable history.

This prototype is successful when ontology growth is **safe, explainable, and reproducible**, not merely automatic.

---

## 2) Core Research Claim
The novelty is **not** generic dynamic ontology growth. The contribution is a closed-loop architecture that performs:

**Observe -> Propose -> Score -> Validate -> Apply/Quarantine -> Audit -> Rollback**

under real streaming drift and failure conditions.

---

## 3) Scope and Non-Goals

### In Scope (Prototype)
- Multi-store architecture: Memgraph + Timescale/Postgres + Qdrant + Redis + MinIO.
- Ontology classes/properties/edges with confidence + provenance.
- Boundary decisions: `extend_existing | create_new | merge_candidate | quarantine`.
- Safety monitors: ghost guard, source death monitor, cascade guard.
- Deterministic gate-based validation and proof exports.

### Out of Scope (For Later Stages)
- Async ingestion orchestration (Stage 4+).
- Full human review UI/workflow platform.
- Generalized internet-scale ontology learning.
- Full production hardening/SRE footprint.

---

## 4) Architecture Responsibilities (Single Source of Truth)

- **Memgraph**: ontology semantics and topology (classes, properties, relationships, hierarchy).
- **Timescale/Postgres**: governance and operations (boundary decisions, change events, connector health, audit trail).
- **Qdrant**: semantic similarity layer for class/property embeddings with payload filtering.
- **Redis**: short-lived runtime state/cache.
- **MinIO**: rescue/quarantine payload storage and proof artifacts.

Design rule: DBs do not autonomously coordinate; the Foundry pipeline coordinates writes using shared IDs/provenance.

---

## 5) Current Status Baseline

### Stage 1 (Foundation) - Complete
- Service stack, seed ontology, query and health checks.

### Stage 2 (Safety/Failure Gates) - Complete
- Property fingerprinting, conflict detection, rescue path, proof export.
- Gate suite and report generation operational.

### Stage 3 (Intelligence Layer) - Complete
- Boundary detector, overlap scoring, embedding refresh, merger flagging.
- Ghost/source/cascade monitors.
- Stage 3 gate suite and proof export operational.

### Stage 4 (Next) - Not Started
- Continuous async ingestion and live external connectors.
- Human review queue integration and API surface.

---

## 6) Implementation Roadmap (Detailed)

## Track A — Governance Data Model Hardening

### A1. Provenance completeness contract
**Goal:** Every ontology mutation carries source, reason, confidence, timestamp, actor/trigger.

- Add a strict provenance checklist for each `ontology_change_events` write path.
- Add validation utility that fails gates if provenance fields are missing.

**Acceptance Criteria**
- 100% of stage gates produce events with complete provenance fields.
- Proof exports include provenance completeness summary.

### A2. Decision schema standardization
**Goal:** Keep `class_boundary_decisions` consistent and comparable across runs.

- Enforce canonical JSON structure for `overlap_scores` and `override_reason`.
- Include source and decision context in every row.

**Acceptance Criteria**
- Boundary rows parse consistently across reruns.
- Gate check validates overlap dict shape and confidence presence.

---

## Track B — Validation and Safety Enforcement

### B1. Constraint validation layer
**Goal:** Prevent unsafe schema activation.

- Introduce explicit pre-activation checks: type compatibility, reserved semantic tags, class status eligibility.
- Ensure `merge_candidate` never auto-merges.
- Ensure cascade remains warning-only (`propagate_changes=False` default preserved).

**Acceptance Criteria**
- Simulations show invalid updates are quarantined/rescued, not activated.
- No gate path performs automatic merge execution.

### B2. Rollback mechanics
**Goal:** Reversible ontology evolution.

- Implement rollback utility from `before_state/after_state` events.
- Add rollback simulation scenario (bad extension then restore).

**Acceptance Criteria**
- Rollback restores class/property state and versions deterministically.
- Rollback proof section appears in export reports.

---

## Track C — Boundary Intelligence Quality

### C1. Threshold calibration package
**Goal:** Replace ad-hoc thresholds with measured tuning.

- Add calibration dataset(s) and expected labels for boundary outcomes.
- Run grid over structural/semantic weights and decision thresholds.
- Pick operating point optimizing safety-weighted objective.

**Acceptance Criteria**
- Selected threshold set documented with metric table.
- Stage 3 gate outcomes stable under selected operating point.

### C2. Ablation framework
**Goal:** Prove contribution of each component.

- Compare full model vs: structural-only, semantic-only, no quarantine, no monitors.

**Acceptance Criteria**
- Exported ablation table shows measurable degradation when governance components are disabled.

---

## Track D — Data and Connector Realism

### D1. Connector reliability profile
**Goal:** Move from static-only confidence to realistic drift behavior.

- Keep static AIS for deterministic gates but add controlled noisy variants (field rename, type drift, null flood).
- Preserve deterministic seed mode for reproducibility.

**Acceptance Criteria**
- Drift simulations reproduce expected decisions and safety responses.
- Gate reports include drift scenario outcomes.

### D2. Stage 4 readiness scaffolding
**Goal:** Prepare async/live ingestion without scope creep.

- Define connector interface contract and event envelope schema.
- Keep current execution synchronous for prototype stability.

**Acceptance Criteria**
- Interface documented and consumed by current scripts.

---

## Track E — Reproducibility and Research Packaging

### E1. Canonical runtime profile
**Goal:** Eliminate environment drift.

- Use `foundry/` profile as canonical run target.
- Document single setup and gate execution path.

**Acceptance Criteria**
- Fresh setup reaches Stage 2 and Stage 3 proof generation deterministically.

### E2. Experiment runner + report pack
**Goal:** One-command reproducible evidence.

- Add unified experiment runner that executes Stage 2+3, ablations, calibration, rollback checks.
- Output timestamped machine-readable and markdown summaries.

**Acceptance Criteria**
- Single command generates full evidence pack under `foundry/reports/`.

### E3. Paper-ready artifact mapping
**Goal:** Directly map code outputs to paper sections.

- Method section -> detector/monitor modules.
- Results section -> gates + ablations + calibration reports.
- Threats section -> drift limits and static connector constraints.

**Acceptance Criteria**
- Research narrative references concrete reproducible artifacts.

---

## 7) Gate Strategy (Must Pass to Claim Milestone)

## Baseline gates
- Stage 2 gate suite pass.
- Stage 3 gate suite pass.

## New governance gates (to add)
- **G15 Provenance Completeness:** all relevant events include full provenance fields.
- **G16 Rollback Integrity:** injected bad mutation can be reverted fully.
- **G17 Ablation Sensitivity:** disabling safety components degrades key metrics as expected.
- **G18 Calibration Stability:** selected thresholds maintain decision quality on held-out drift scenarios.

Milestone is complete only when baseline + new governance gates pass.

---

## 8) Success Metrics

### Decision Quality
- Boundary decision precision/recall/F1 for extend/create/merge/quarantine.

### Safety & Integrity
- False merge rate (must remain near-zero in prototype).
- Unsafe activation rate.
- Quarantine precision.
- Cascade warning coverage for affected children.

### Governance
- Provenance completeness rate.
- Audit trace reconstruction success.
- Rollback success rate.

### Operational
- Gate pass rate.
- Reproducibility across reruns.
- Mean time to detect and recover from simulated source death.

---

## 9) Anti-Drift Rules (Do Not Deviate)

1. Do not optimize for autonomy at the expense of safety.
2. Never auto-merge classes in prototype mode.
3. Keep cascade monitoring-only; no auto-propagation.
4. Keep human-defined core classes protected from ghosting.
5. Always refresh embeddings after schema extension.
6. Every schema mutation must be auditable and reversible.
7. Keep deterministic path for all gate and proof scripts.

---

## 10) Execution Rhythm

- Weekly cycle:
  - Plan scoped changes for one track.
  - Implement + run relevant gates.
  - Export proof artifacts.
  - Record deltas in this plan and docs.

- Release checkpoints:
  - **Checkpoint A:** governance data model hardening complete.
  - **Checkpoint B:** rollback + ablation package complete.
  - **Checkpoint C:** calibration + reproducibility pack complete.
  - **Checkpoint D:** submission-ready research artifact.

---

## 11) Immediate Next Actions (Priority Order)

1. Add provenance completeness validator and report section.
2. Implement rollback simulation + gate.
3. Add ablation runner and metrics summary.
4. Add threshold calibration script with saved operating profile.
5. Consolidate reproducible one-command experiment export.

---

## 12) Definition of Done (Prototype Objective Achieved)

The prototype objective is achieved when:
- Stage 2 and Stage 3 gates pass consistently,
- governance gates (G15–G18) pass,
- proof artifacts are reproducible,
- and the system demonstrates safe, explainable, reversible ontology evolution under simulated drift and failure.
