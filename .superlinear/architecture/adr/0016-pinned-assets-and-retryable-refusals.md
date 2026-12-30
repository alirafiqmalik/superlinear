# Pin managed assets in the declaration and refuse unavailable storage with 503

[ADR 0017](0017-persistent-unity-assets.md) replaces the local-only source rule.
[ADR 0018](0018-scratch-asset-verification.md) amends the full verification rule for unchanged scratch files.
[ADR 0019](0019-home-first-assets-and-idle-retirement.md) adds home-first placement and idle retirement.

Accepted on 2026-12-20.

A managed campaign names its pinned inputs (an image, a runtime, a model, a dataset) by asset name. The operator catalog maps each name to a controller-host file, its size and its SHA-256. Before this decision, the project could not state which bytes it expected.

## What went wrong

An offline check of plugin version 0.24.0 with a synthetic two-campaign fixture showed four gaps:

- The controller used the current catalog digest and ignored any digest in the declaration. When the operator replaced a catalog entry under the same name, a new campaign silently got different input bytes.
- When managed storage was off, the controller accepted `assets` and `container` and ignored them. The job then ran with no image and no asset variable.
- A missing asset source passed plan and acceptance. It failed later, at staging, after the campaign was accepted.
- A refusal that can pass later (scratch lease, quota, no result pool, no storage location) had the same status as an invalid declaration: 400. A caller could not tell "correct the file" from "try again later". MCP clients see only the reply text, and the text did not contain the status.

## Decision

- **Pins.** In managed mode a declaration that names assets gives `asset_sha256`, one 64-digit lowercase hex digest for each name. A missing, extra or malformed key is 400. A digest that differs from the catalog is 409 at plan and at acceptance, before placement, publication or reservation. The pin is part of the declaration, so it is part of the request identity. An identical resend still returns the frozen record without a new resolution.
- **Path-free asset record.** The plan reply and every campaign reply contain `assets[]` with `name`, `kind`, `size_bytes` and `sha256` only. Projects store these fields as evidence. `spec.backend.assets[]` keeps the operator path for the controller.
- **Source check.** Plan and acceptance check with `lstat` that each source is a regular, single-link file with the pinned size and no symbolic-link component. The check reads metadata only. Staging still hashes the file before any submission.
- **Asset fields need managed storage.** With `managed_storage` empty, `assets`, `asset_sha256` and `tasks[].container` are 400.
- **503 for unavailable storage.** A new `Unavailable` error (a `CampaignError` with status 503) covers the scratch lease, scratch quota, result pool, ordered storage location and asset source refusals. Nothing is accepted or reserved. Worker paths keep their text in `campaign.error`; their behavior does not change.
- **Status in every error body.** HTTP and MCP error bodies contain `"status": <HTTP status>`.

[The runner contract](../../../docs/reference/runner-contract.md) gives the full rules and the test plan.

## Consequences

- A managed declaration with assets and no pins fails with 400 after the upgrade. No shipped runner, skill or script sent `assets`. Repository tests and the documentation example are updated.
- A caller that matched 400 for capacity or lease refusals must also accept 503.
- A catalog replacement no longer changes the input of a new campaign without notice. The project must update its pin, so the change is visible in its declaration and its evidence.
- The source check adds one `lstat` and one path resolution for each asset to plan and acceptance.
- The command line client still exits with 1 for every error. Distinct exit codes are possible later work.
