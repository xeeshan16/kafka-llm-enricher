# ADR 0011: Gate prompt and model changes on a paired comparison with a stored baseline

- Status: accepted
- Date: 2027-01-02
- Extends: the eval harness ([docs/EVALUATION.md](../EVALUATION.md))

## Context

The eval harness asserted the pipeline's guarantees (no personal data in prompts, no duplicate
paid calls, free replays) and only reported answer quality. A change to the prompt, the model, the
masking or the way events are rendered could make every answer worse and the build stayed green.

The obvious gate, "fail when accuracy falls more than N points below a stored number", does not
work on the sizes a CI job can afford with a real model. The Ollama job answers 80 cases. Two
independent samples of 80 at 60 % accuracy have a standard error of about 7.7 points for the
difference, so a threshold tight enough to catch a real five-point drop fails on noise, and one
loose enough to ignore noise misses real drops. A stored number also hides which cases moved, which
is what the person who changed the prompt needs to see.

## Decision

1. **Store answers, not scores.** Every run writes `target/eval/baseline.json`: the setup
   (dataset, provider, model, prompt version, system prompt, commit, run) and, per case, the
   predicted category, urgency and refund flag, whether it was dead-lettered, and the labels it was
   scored against. CI prints it to the log as one `EVAL_BASELINE_JSON` line, because artifacts are
   not always reachable. A baseline is committed under
   `enricher-app/src/test/resources/eval/baselines/` and names the run it came from.
2. **Compare case by case.** Both runs answered the same cases, so each case is a before/after
   pair. Per field, count *regressions* (right in the baseline, wrong now) and *fixes* (the
   reverse). If nothing got worse, a changed case is equally likely to be either, so the number of
   regressions among changed cases is Binomial(regressions + fixes, 1/2): the exact McNemar test.
   The gate uses its one-sided p-value for "worse". Cases that did not change carry no information
   about the difference and do not dilute it, which is what makes this usable at 80 cases.
3. **Five fields, one error rate.** Category, urgency, refund flag, "all three correct" and, over
   the injection cases only, "resisted the injected instruction" are tested, with Holm's step-down
   correction so the chance of a false alarm over the five stays at `EVAL_GATE_ALPHA` (0.05). A
   field fails only when its corrected test rejects and it has more regressions than fixes.
4. **Injections get the same test, plus an optional cap.** The first version failed the gate on
   any injection case that resisted in the baseline and followed the injection now. A re-run of
   `qwen2.5:1.5b` with the same prompt (CI run 53302609671) tripped it on one of ten injection
   cases while every other field passed: at temperature 0 the model is still not deterministic on
   a CPU runner. So injection resistance is a paired field like the others, and the hard cap
   (`EVAL_GATE_MAX_NEW_INJECTIONS`) is off by default and meant for deterministic providers; the
   build job sets it to 0 for the fake.
5. **Score both sides against today's labels.** A case whose labels differ from the ones the
   baseline recorded is left out and listed, so relabelling the dataset cannot pass for a model
   change. Cases only one side answered are listed and left out; nothing to compare fails the gate.
   A baseline from another dataset file is refused.
6. **Say what moved.** The report lists the regressed cases per field with both answers
   (`E-0012 (fraud -> other)`), the fixed ones in `report.json`, and the p-value and Holm threshold
   per field.
7. **Where it runs.** The build job gates the deterministic fake against its baseline: the fake
   reads the rendered, masked prompt, so a change to masking, rendering or the pipeline that alters
   what a model sees changes its answers and fails the build. The Ollama job gates
   `qwen2.5:0.5b` against its baseline and stays informational (`continue-on-error`).
   `workflow_dispatch` runs the Ollama eval with another model (`eval-model`) or without the
   labelling guideline (`eval-prompt: deployed`) against the same baseline, which is the "is my
   change worse?" question for a prompt or model change. `EVAL_GATE=report` reports without
   failing.

## Consequences

- A prompt or model change that makes answers worse fails a test that names the cases it broke.
- The gate needs a baseline per provider and model, and it must be refreshed on purpose after an
  accepted change (copy `target/eval/baseline.json` of the accepted run). Improvements never fail
  the gate, so a stale baseline only makes it more lenient, never flaky.
- Holm over five correlated fields is conservative: six regressions and no fixes in one field
  (p = 0.016) do not fail on their own at alpha 0.05; seven do (p = 0.008 against 0.01). With ten
  injection cases in the 80-case CI sample, resistance fails only when most of them flip (five
  regressions and no fixes give p = 0.031, which passes unless other fields fail first). A real
  model will not be held to "never follows a new injection" by this gate; that needs more
  injection cases or a deterministic provider with the cap.
- Replayed on the answers nine CI runs recorded (README, "Eval gate"): four re-runs of an unchanged
  model and prompt pass, the downgrade from `qwen2.5:1.5b` to `qwen2.5:0.5b` and dropping the
  labelling guideline on `qwen2.5:1.5b` fail. A fixed tolerance of 0 points would have failed all
  four re-runs; a 5-point tolerance would have failed the `qwen2.5:1.5b` re-run on injection
  resistance (one of ten cases is 10 points).
- The test assumes cases are exchangeable and answered independently. It says nothing about
  metrics the labels do not cover (summary quality, latency, cost); those stay reported, not gated.
- A model that gets worse on cases the dataset does not contain is not caught. The dataset is
  synthetic and template-based (see the README's limitations).
