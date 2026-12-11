# RGU

An **RGU** (Reference GPU Unit) is a normalized unit of GPU compute: one number
per GPU model that says what that GPU is _worth_ relative to the others. It was
introduced by the Digital Research Alliance of Canada (DRAC) in 2024 to
request, allocate and measure GPU resources, and Mila uses the same scale so
that its figures are comparable with the Alliance's.

A cluster's GPU capacity is the sum of the RGU of its GPUs, and a job's GPU
allocation is

    RGU = GPU count × weight of that GPU model

so an eight-GPU H100 node is `8 × 12.17 ≈ 97 RGU`, while an eight-GPU
A100 40 GB node is `8 × 4 = 32 RGU`. One scale lets a fleet of mixed hardware,
or two fleets, be added up and compared at all.

## The weights

Values for the GPUs Mila runs, on the RGU scale:

| GPU model                      | RGU   |
| ------------------------------ | ----- |
| V100-SXM2-32GB                 | 2.57  |
| RTX8000                        | 2.97  |
| A100-SXM4-40GB                 | 4.00  |
| A100-SXM4-80GB, A100-PCIe-80GB | 4.80  |
| A6000                          | 4.93  |
| L40S                           | 10.36 |
| H100-SXM5-80GB                 | 12.17 |

These are computed, not tabulated by hand. IGUANE's figure-of-merit version
`1.0` — which _is_ the RGU definition — is a weighted sum of performance
ratios against a reference card, the A100-SXM4-40GB:

    RGU = 1.6 × (fp16 / ref fp16)
        + 1.6 × (fp32 / ref fp32)
        + 0.8 × (memory / ref memory)

that is, 40 % tensor (fp16) throughput, 40 % single-precision (fp32)
throughput, 20 % memory capacity. A card with no fp16 figure falls back to its
fp32 one. For the H100, against the A100 40 GB:

| Term      | TFLOPS / GB, card / reference | × weight   |
| --------- | ----------------------------- | ---------- |
| fp16      | 989.4 / 311.9 = 3.173         | 5.076      |
| fp32      | 66.9 / 19.5 = 3.433           | 5.492      |
| memory    | 80 / 40 = 2.000               | 1.600      |
| **Total** |                               | **12.168** |

Note the weights sum to 4, so the **reference card is worth 4 RGU, not 1**.
That is a convention of the DRAC scale, not a normalization: only the ratios
between models carry meaning. It also explains the odd values, e.g. why an
A100 80 GB is worth 4.8 and not "a bit more": same compute, so only the memory
term moves, `1.6 + 1.6 + 0.8 × 2`.

## MIG slices

A MIG (Multi-Instance GPU) is one physical GPU partitioned into smaller
independent GPUs, `1g.20gb` and `3g.40gb` being typical slice names. A slice is
worth a share of its parent rather than a whole card: the A100 family uses the
one-seventh rule (`ng` → `n/7` of the parent), the H100 its own fractions
(`1g` → 1/8, `2g` → 2/8, `3g` → 5/11, `4g` → 1/2).

Two weight tables exist, and they only ever disagree on MIG slices. The _Mila_
weight uses the fractions above. The _DRAC_ weight uses the values the
Alliance publishes for H100 slices where it publishes them — `1g` 1.74, `2g`
3.48, `3g` 6.1 — which are not the same as the fractions, and the Mila
weight everywhere else. Usage reporting uses the DRAC weight, on Mila clusters
included, so that the reported figures come as close as possible to what the
Alliance itself would compute.

## RGU-hours

RGU is a rate, not an amount: it says how much GPU a job holds, not for how
long. The quantity that is reported and compared is the **RGU-hour**, RGU ×
hours, and a period's usage is the sum of it over its jobs.

    4 × H100 for 30 h  →  4 × 12.17 × 30  ≈ 1460 RGU-h
    8 × A100 40GB for 1 week  →  8 × 4 × 168 = 5376 RGU-h

Weekly quantities read better in **RGU-weeks** (RGU-h ÷ 168). Dividing by
`4.8 × 168` instead gives **A100-80GB-weeks**, the same total expressed in
whole reference cards running for a week — easier for a reader to picture than
a bare RGU count.

## What an RGU is not

- **Not an hour of wall-clock, nor a node-hour.** Two jobs of the same length
  on different hardware used different amounts of compute; RGU is what makes
  that comparable.
- **Not the Slurm `billing` field.** Slurm's billing unit is what an account is
  charged against for fair-share scheduling, and it folds in the CPUs and
  memory a job reserves, on per-cluster weights. It is a scheduling currency,
  not a measure of GPU capability.
- **Not a measure of use.** RGU counts what a job was _allocated_. Whether it
  ran anything on those GPUs is a separate utilization measurement; allocated
  RGU multiplied by it gives used RGU, and the rest wasted.

## Further reading

- [Allocations and compute scheduling](https://docs.alliancecan.ca/wiki/Allocations_and_compute_scheduling#Ratios_in_bundles) —
  the Alliance's own definition and published ratios.
- IGUANE's `iguane/fom.py`, whose FoM `1.0` implements this definition and
  carries the hardware figures it reads.
- [Dashboard](dev_overview/dashboard.md) and
  [Underusage notifications](dev_overview/usage_notifications.md) for how SARC
  applies RGU.
