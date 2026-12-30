package io.github.xeeshan16.enricher.ledger;

import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.util.Objects;

/**
 * An unusable answer kept in the ledger for a while, so that replaying the record does not pay the
 * model again for the same answer. Only the classification is stored, never the answer text.
 *
 * @param reason the failure reason's name, as written to the dead-letter header (for example {@code
 *     INVALID_JSON})
 * @param detail why the answer was unusable, at most {@link #MAX_DETAIL} characters
 * @param responseModel the model that actually answered
 * @param usage tokens spent on the answer, repairs included
 */
public record StoredFailure(String reason, String detail, String responseModel, TokenUsage usage) {

  /** Longest detail kept; longer ones are cut, the same way for every ledger. */
  public static final int MAX_DETAIL = 1000;

  public StoredFailure {
    Objects.requireNonNull(reason, "reason");
    Objects.requireNonNull(responseModel, "responseModel");
    Objects.requireNonNull(usage, "usage");
    detail = detail == null ? "" : detail;
    if (detail.length() > MAX_DETAIL) {
      detail = detail.substring(0, MAX_DETAIL);
    }
  }
}
