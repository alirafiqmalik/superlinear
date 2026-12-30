# Keep assets on Unity at home first and retire them to Drive after 15 days without use

Accepted on 2026-12-23.

This amends the placement and lifetime rules in [ADR 0017](0017-persistent-unity-assets.md).

## Context

Results, setup files and scratch had one common cleanup policy. With all delays at zero, the scratch lease ended as soon as a campaign finished, and the staged models, runtimes and images went away with it. The next campaign uploaded the same files again from the controller host. Three campaigns on one day each spent 20 to 26 minutes on the same 15.6 GB. ADR 0017 gave a file a permanent place, but only under the PI root, only by an operator command, and with no rule for the end of its life.

Results and inputs have opposite lifetimes. A result is written once and must leave Unity quickly. An input is read many times and must stay near the compute nodes.

## Decision

- **Placement.** A persistent asset goes to the home root. It goes to the PI root only when the home quota, its buffer and the active reservations leave no room. The catalog entry records `location`. An entry without `location` is from ADR 0017 and stays under the PI root.
- **No upload when Unity has the bytes.** The controller looks for a verified copy in home, PI and scratch and copies it inside the cluster. `--from-unity` pins a file that is already on Unity. The controller host uploads a file only when Unity does not have it.
- **Own copies.** A campaign binds only files under the operator's roots. Shared model folders of the site can be a copy source, not a runtime dependency.
- **Promotion.** With `asset_idle_seconds` above zero, a catalog asset that a campaign used and that still exists only on scratch gets a persistent copy.
- **Retirement.** An asset that no unfinished campaign names, and that no campaign used for `asset_idle_seconds`, moves to private Drive. The controller verifies the Drive copy, records its identity in the catalog, and only then removes the Unity file. A failure keeps the file on Unity. The next campaign that pins the asset restores it before acceptance. The policy value is 15 days.
- **Results.** With `automatic_reclaim`, the controller removes the Unity copy of a result after the frozen retention time, with the same checks as an explicit reclamation.
- **Directory assets.** An asset can have `"format": "squashfs"`. The job mounts the one pinned file as a read-only directory at `/hpc-assets/<NAME>`. No job extracts it.

The lifecycle has its own thread and lock. A copy or a Drive transfer does not hold the campaign lock and does not delay a Worker pass.

## Consequences

A second campaign with the same inputs sends no asset bytes. The start cost is one digest check on the compute node.

Persistent assets use the personal quota that results also use as a staging place. The home buffer protects both. When home is full, new assets and results go to the PI root.

The first restore after retirement costs one Drive download. This is the price for quota that nothing used for 15 days.

Scratch can expire at any time without an effect on inputs, so scratch can go back to a short idle delay when all used assets have a persistent copy.
