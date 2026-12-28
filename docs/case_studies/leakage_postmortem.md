# Leakage postmortem: future-dependent observations

## Incident

An earlier research pipeline used candle/technical preprocessing whose observation boundary was
not proven causal. Parts of the feature population and normalization could depend on information
that was only known after the decision time. Because model quality was measured on tensors built
by that pipeline, the affected checkpoints and metrics could not be treated as reliable evidence.

No private result from that pipeline is included here.

## Why the defect was dangerous

Future leakage does not need to expose a target column directly. It can enter through:

- a candle made visible before its close;
- normalization fitted on future rows;
- row selection conditioned on whether a future label exists;
- backfilled missing values using later observations;
- receive-time sorting that changes historical event order;
- an OHLC high/low path whose intrabar order is unknowable.

Such errors can improve apparent validation results while making live behavior worse. More data
or a larger model cannot repair the invalid observation contract.

## Containment

- affected tensors, normalizations, checkpoints, and reported metrics were excluded as causal
  evidence;
- legacy feature implementations were used only as defect evidence unless independently
  repaired;
- raw internal migration history and private experiment results are not part of the portfolio
  edition.

## Structural repair

The canonical implementation now enforces:

1. fixed observation population independent of labels/horizons;
2. explicit availability, readiness, age, gap, reset, and missingness masks;
3. explicit historical-event-time or observed knowledge-time ordering without receive-time
   look-ahead;
4. closed-candle availability checks, with mixed time units rejected;
5. prefix-invariance under future-suffix perturbation;
6. content-bound caches that detect same-row-count corruption;
7. executable quote labels that read one quote per timestamp and never guess an intrabar order;
8. one shared fill/cost implementation for replay and labels;
9. immutable manifests and allocation guards for official evaluations.

## Verification

Synthetic tests reproduce the dangerous edge cases: future suffix changes, poisoned target fields,
sequence gaps, missing snapshots, unknown intrabar ordering, changed source bytes, and premature
sealed access. Tests fail closed when the invariant cannot be established.

## Remaining lesson

Causal integrity is necessary but not sufficient. A pipeline can be perfectly causal and still
have no predictive edge, poor market coverage, unrealistic execution assumptions, or unstable
labels. Therefore integrity results and profitability claims must remain separate. This
repository makes no profitability claim.
