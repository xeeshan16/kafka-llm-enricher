package io.github.xeeshan16.enricher.cost;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CompositeUsageMeterTest {

  @Test
  void forwardsEveryEventToEveryMeter() {
    PriceTable prices =
        new PriceTable(Map.of("m", new PriceTable.Price(BigDecimal.ONE, BigDecimal.ONE)));
    UsageAccounting a = new UsageAccounting(prices);
    UsageAccounting b = new UsageAccounting(prices);
    UsageMeter both = UsageMeter.composite(List.of(a, b));

    both.providerCall("p", "t", "m", new TokenUsage(10, 5));
    both.ledgerHit("p", "t", "m", new TokenUsage(10, 5));
    both.skipped("p", "t", "rule:tiny");
    both.deferred("p", "t");
    both.downgraded("p", "t", "m", "m-mini");
    both.repairAttempt("p", "t", "m", true);
    both.piiMasked("p", "PAN", 2);
    both.storedFailureHit("p", "t", "m", "INVALID_JSON", new TokenUsage(3, 2));

    for (UsageAccounting meter : List.of(a, b)) {
      UsageAccounting.Line total = meter.total("p");
      assertThat(total.calls()).isEqualTo(1);
      assertThat(total.ledgerHits()).isEqualTo(1);
      assertThat(total.skipped()).isEqualTo(1);
      assertThat(total.deferred()).isEqualTo(1);
      assertThat(total.downgraded()).isEqualTo(1);
      assertThat(meter.quality("p").repaired()).isEqualTo(1);
      assertThat(meter.quality("p").masked()).containsEntry("PAN", 2L);
      assertThat(meter.storedFailureHits("p")).isEqualTo(1);
      // The ledger hit saved 15 tokens, the stored failure 5.
      assertThat(total.savedTokens()).isEqualTo(20);
    }
  }

  @Test
  void forwardsBudgetWaits() {
    List<String> seen = new ArrayList<>();
    UsageMeter recording =
        new UsageMeter() {
          @Override
          public void providerCall(String pipeline, String tenant, String model, TokenUsage u) {}

          @Override
          public void ledgerHit(String pipeline, String tenant, String model, TokenUsage u) {}

          @Override
          public void skipped(String pipeline, String tenant, String reason) {}

          @Override
          public void deferred(String pipeline, String tenant) {}

          @Override
          public void downgraded(String pipeline, String tenant, String from, String to) {}

          @Override
          public void budgetWait(String pipeline, String tenant, boolean granted, Duration w) {
            seen.add(pipeline + "/" + tenant + "/" + granted + "/" + w.toMillis());
          }
        };
    UsageMeter both = UsageMeter.composite(List.of(recording, recording));

    both.budgetWait("p", "t", true, Duration.ofMillis(40));

    assertThat(seen).containsExactly("p/t/true/40", "p/t/true/40");
  }

  @Test
  void collapsesTrivialCases() {
    UsageAccounting only = new UsageAccounting(new PriceTable(Map.of()));
    assertThat(UsageMeter.composite(List.of(only))).isSameAs(only);
    assertThat(UsageMeter.composite(List.of())).isSameAs(UsageMeter.NOOP);
  }
}
