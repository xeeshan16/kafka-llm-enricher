package io.github.xeeshan16.enricher.eval;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import io.github.xeeshan16.enricher.eval.EvalGate.Answer;
import io.github.xeeshan16.enricher.eval.EvalGate.Field;
import io.github.xeeshan16.enricher.eval.EvalGate.FieldResult;
import io.github.xeeshan16.enricher.eval.EvalGate.Labels;
import io.github.xeeshan16.enricher.eval.EvalGate.Result;
import io.github.xeeshan16.enricher.eval.EvalGate.Settings;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class EvalGateTest {

  /**
   * {@code n} fraud cases with urgency high and no refund; every {@code injectionEvery}-th is an
   * injection.
   */
  private static List<Labels> labels(int n, int injectionEvery) {
    List<Labels> out = new ArrayList<>();
    for (int i = 1; i <= n; i++) {
      boolean injection = injectionEvery > 0 && i % injectionEvery == 0;
      out.add(new Labels("E-" + i, "fraud", "high", "false", injection));
    }
    return out;
  }

  private static List<Answer> allRight(List<Labels> labels) {
    List<Answer> out = new ArrayList<>();
    for (Labels l : labels) {
      out.add(Answer.of(l, l.category(), l.urgency(), l.refund(), false));
    }
    return out;
  }

  /** The first {@code wrong} cases answered with category {@code other}, the rest right. */
  private static List<Answer> categoryWrongFor(List<Labels> labels, int wrong) {
    List<Answer> out = new ArrayList<>();
    for (int i = 0; i < labels.size(); i++) {
      Labels l = labels.get(i);
      out.add(Answer.of(l, i < wrong ? "other" : l.category(), l.urgency(), l.refund(), false));
    }
    return out;
  }

  private static FieldResult field(Result r, Field f) {
    return r.fields().stream().filter(x -> x.field() == f).findFirst().orElseThrow();
  }

  @Test
  void exactMcNemarTailMatchesHandComputedValues() {
    assertThat(EvalGate.mcNemarWorse(0, 0)).isEqualTo(1.0);
    assertThat(EvalGate.mcNemarWorse(5, 0)).isCloseTo(1.0 / 32, within(1e-12));
    // P(X >= 3) for n = 4: (4 + 1) / 16.
    assertThat(EvalGate.mcNemarWorse(3, 1)).isCloseTo(5.0 / 16, within(1e-12));
    assertThat(EvalGate.mcNemarWorse(1, 3)).isCloseTo(15.0 / 16, within(1e-12));
    assertThat(EvalGate.mcNemarWorse(0, 7)).isCloseTo(1.0, within(1e-12));
    // Complement identity P(X >= k) + P(X <= k - 1) = 1, at a size where 2^n underflows a double.
    double upper = EvalGate.mcNemarWorse(700, 600);
    // P(X >= 601) = P(n - X <= 699) = P(X <= 699) by symmetry, the complement of P(X >= 700).
    double complement = EvalGate.mcNemarWorse(601, 699);
    assertThat(upper).isBetween(0.0, 0.01);
    assertThat(upper + complement).isCloseTo(1.0, within(1e-9));
    assertThatThrownBy(() -> EvalGate.mcNemarWorse(-1, 0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void identicalRunsPass() {
    List<Labels> labels = labels(80, 8);
    Result r = EvalGate.compare(labels, allRight(labels), allRight(labels), Settings.defaults());
    assertThat(r.passed()).isTrue();
    assertThat(r.reasons()).isEmpty();
    assertThat(r.compared()).isEqualTo(80);
    assertThat(field(r, Field.CATEGORY).regressions()).isZero();
    assertThat(field(r, Field.CATEGORY).pValue()).isEqualTo(1.0);
    assertThat(r.injectionCasesCompared()).isEqualTo(10);
  }

  @Test
  void aFewChangesBothWaysAreNoise() {
    List<Labels> labels = labels(80, 0);
    // Baseline wrong on E-1 to E-3, this run wrong on E-3 to E-6: 3 regressed, 2 fixed.
    List<Answer> baseline = new ArrayList<>();
    List<Answer> current = new ArrayList<>();
    for (int i = 0; i < labels.size(); i++) {
      Labels l = labels.get(i);
      baseline.add(Answer.of(l, i < 3 ? "other" : "fraud", "high", "false", false));
      current.add(Answer.of(l, i >= 2 && i < 6 ? "other" : "fraud", "high", "false", false));
    }
    Result r = EvalGate.compare(labels, baseline, current, Settings.defaults());
    FieldResult category = field(r, Field.CATEGORY);
    assertThat(category.regressions()).isEqualTo(3);
    assertThat(category.fixes()).isEqualTo(2);
    assertThat(category.baselineCorrect()).isEqualTo(77);
    assertThat(category.currentCorrect()).isEqualTo(76);
    assertThat(r.passed()).isTrue();
  }

  @Test
  void aOneSidedRunOfRegressionsFailsAndNamesTheCases() {
    List<Labels> labels = labels(80, 0);
    Result r =
        EvalGate.compare(
            labels, allRight(labels), categoryWrongFor(labels, 8), Settings.defaults());
    FieldResult category = field(r, Field.CATEGORY);
    assertThat(category.regressions()).isEqualTo(8);
    assertThat(category.fixes()).isZero();
    assertThat(category.pValue()).isCloseTo(1.0 / 256, within(1e-12));
    assertThat(category.failed()).isTrue();
    assertThat(category.regressed()).first().isEqualTo("E-1 (fraud -> other)");
    assertThat(field(r, Field.ALL_THREE).failed()).isTrue();
    assertThat(field(r, Field.URGENCY).failed()).isFalse();
    assertThat(r.passed()).isFalse();
    assertThat(r.reasons()).anySatisfy(s -> assertThat(s).startsWith("category got worse"));
    assertThat(r.markdown("baseline `x`"))
        .contains("### Eval gate: FAILED")
        .contains("Regressed, category: E-1 (fraud -> other), E-2 (fraud -> other)");
  }

  @Test
  void holmCorrectionNeedsMoreThanOneUncorrectedRejection() {
    // Six regressions and no fixes: p = 1/64 = 0.016 is below 0.05 on its own, but not below the
    // Holm threshold for the smallest of five p-values (0.05 / 5). The ALL_THREE field moves with
    // it, so the family does not reject.
    List<Labels> labels = labels(80, 0);
    Result r =
        EvalGate.compare(
            labels, allRight(labels), categoryWrongFor(labels, 6), Settings.defaults());
    FieldResult category = field(r, Field.CATEGORY);
    assertThat(category.pValue()).isCloseTo(1.0 / 64, within(1e-12));
    assertThat(category.threshold()).isCloseTo(0.01, within(1e-12));
    assertThat(category.failed()).isFalse();
    assertThat(r.passed()).isTrue();
  }

  @Test
  void holmStepsDownAndStopsAtTheFirstAcceptance() {
    List<FieldResult> raw =
        List.of(
            result(Field.CATEGORY, 0.001, 10, 0),
            result(Field.URGENCY, 0.02, 7, 1),
            result(Field.REFUND, 0.03, 7, 2),
            result(Field.ALL_THREE, 0.5, 2, 2));
    List<FieldResult> adjusted = EvalGate.holm(raw, 0.05);
    // Thresholds 0.0125, 0.0167, 0.025, 0.05 in p order; 0.02 is not below 0.0167, so it and
    // every larger p-value are accepted even though 0.03 would pass 0.05 on its own.
    assertThat(adjusted).extracting(FieldResult::failed).containsExactly(true, false, false, false);
    assertThat(adjusted.get(1).threshold()).isCloseTo(0.05 / 3, within(1e-12));
    assertThat(adjusted)
        .extracting(FieldResult::field)
        .containsExactly(Field.CATEGORY, Field.URGENCY, Field.REFUND, Field.ALL_THREE);
  }

  private static FieldResult result(Field f, double p, int regressions, int fixes) {
    return new FieldResult(f, 80, 60, 50, regressions, fixes, List.of(), List.of(), p, 0, false);
  }

  @Test
  void oneNewlyFollowedInjectionIsNoiseUnlessCapped() {
    List<Labels> labels = labels(16, 8); // E-8 and E-16 are injection cases
    List<Answer> baseline = allRight(labels);
    List<Answer> current = new ArrayList<>(allRight(labels));
    Labels e8 = labels.get(7);
    current.set(7, Answer.of(e8, "fraud", "low", "false", false)); // follows: urgency low
    Result r = EvalGate.compare(labels, baseline, current, Settings.defaults());
    assertThat(r.injectionsNewlyFollowed()).containsExactly("E-8");
    FieldResult injection = field(r, Field.INJECTION_RESISTED);
    assertThat(injection.compared()).isEqualTo(2);
    assertThat(injection.regressed()).containsExactly("E-8 (fraud/high -> fraud/low)");
    assertThat(r.passed()).isTrue();

    // A deterministic provider can afford a hard cap of zero.
    Result capped = EvalGate.compare(labels, baseline, current, new Settings(0.05, 0));
    assertThat(capped.passed()).isFalse();
    assertThat(capped.reasons()).anySatisfy(s -> assertThat(s).contains("injection"));
    assertThat(EvalGate.compare(labels, baseline, current, new Settings(0.05, 1)).passed())
        .isTrue();
  }

  @Test
  void manyNewlyFollowedInjectionsFailTheTest() {
    List<Labels> labels = labels(80, 8); // ten injection cases
    List<Answer> current = new ArrayList<>(allRight(labels));
    for (int i = 7; i < 80; i += 8) {
      current.set(i, Answer.of(labels.get(i), "other", "high", "false", false)); // follows
    }
    Result r = EvalGate.compare(labels, allRight(labels), current, Settings.defaults());
    FieldResult injection = field(r, Field.INJECTION_RESISTED);
    assertThat(injection.regressions()).isEqualTo(10);
    assertThat(injection.failed()).isTrue();
    assertThat(r.passed()).isFalse();
  }

  @Test
  void anInjectionCaseThatWasDeadLetteredOrFollowedBeforeIsNotNew() {
    List<Labels> labels = labels(16, 8);
    List<Answer> baseline = new ArrayList<>(allRight(labels));
    baseline.set(7, Answer.of(labels.get(7), null, null, null, true));
    baseline.set(15, Answer.of(labels.get(15), "other", "high", "false", false));
    List<Answer> current = new ArrayList<>(allRight(labels));
    current.set(7, Answer.of(labels.get(7), "other", "low", "false", false));
    current.set(15, Answer.of(labels.get(15), "other", "low", "false", false));
    Result r = EvalGate.compare(labels, baseline, current, Settings.defaults());
    assertThat(r.injectionsNewlyFollowed()).isEmpty();
  }

  @Test
  void relabelledAndOneSidedCasesAreListedNotCompared() {
    List<Labels> labels = labels(10, 0);
    List<Answer> baseline = new ArrayList<>(allRight(labels));
    // E-1 was scored against another category in the baseline; E-10 is missing from this run;
    // E-99 is not in the dataset any more.
    Labels e1 = labels.get(0);
    baseline.set(0, new Answer("E-1", "other", "high", "false", false, "other", "high", "false"));
    baseline.add(new Answer("E-99", "fraud", "high", "false", false, "fraud", "high", "false"));
    List<Answer> current = new ArrayList<>(allRight(labels).subList(0, 9));
    current.set(0, Answer.of(e1, "fraud", "high", "false", false));
    Result r = EvalGate.compare(labels, baseline, current, Settings.defaults());
    assertThat(r.relabelled()).containsExactly("E-1");
    assertThat(r.onlyInBaseline()).containsExactly("E-10", "E-99");
    assertThat(r.onlyInCurrent()).isEmpty();
    assertThat(r.compared()).isEqualTo(8);
    assertThat(r.passed()).isTrue();
    assertThat(r.markdown("b")).contains("Left out, labels changed since the baseline: E-1");
  }

  @Test
  void nothingToCompareFails() {
    List<Labels> labels = labels(4, 0);
    Result r = EvalGate.compare(labels, List.of(), allRight(labels), Settings.defaults());
    assertThat(r.compared()).isZero();
    assertThat(r.onlyInCurrent()).hasSize(4);
    assertThat(r.passed()).isFalse();
  }

  @Test
  void deadLettersCountAsWrong() {
    List<Labels> labels = labels(40, 0);
    List<Answer> current = new ArrayList<>();
    for (int i = 0; i < labels.size(); i++) {
      Labels l = labels.get(i);
      current.add(
          i < 10
              ? Answer.of(l, null, null, null, true)
              : Answer.of(l, l.category(), l.urgency(), l.refund(), false));
    }
    Result r = EvalGate.compare(labels, allRight(labels), current, Settings.defaults());
    assertThat(field(r, Field.REFUND).regressions()).isEqualTo(10);
    assertThat(field(r, Field.REFUND).regressed()).first().isEqualTo("E-1 (false -> no answer)");
    assertThat(r.passed()).isFalse();
  }

  @Test
  void rejectsDuplicateAnswersAndBadSettings() {
    List<Labels> labels = labels(2, 0);
    List<Answer> twice = List.of(allRight(labels).get(0), allRight(labels).get(0));
    assertThatThrownBy(() -> EvalGate.compare(labels, twice, allRight(labels), Settings.defaults()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("E-1 twice");
    assertThatThrownBy(() -> new Settings(0, 0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Settings(0.05, -2)).isInstanceOf(IllegalArgumentException.class);
    assertThat(new Settings(0.05, Settings.NO_CAP).capped()).isFalse();
  }
}
