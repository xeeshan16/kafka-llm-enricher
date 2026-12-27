package io.github.xeeshan16.enricher.cost;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The listeners of a {@link BudgetReleaseFeed}, for implementations to publish notices to. */
public final class ReleaseListeners {

  private static final Logger log = LoggerFactory.getLogger(ReleaseListeners.class);

  private final List<BudgetReleaseFeed.Listener> listeners = new CopyOnWriteArrayList<>();

  /** Adds {@code listener} until the returned subscription is closed. */
  public BudgetReleaseFeed.Subscription add(BudgetReleaseFeed.Listener listener) {
    BudgetReleaseFeed.Listener l = Objects.requireNonNull(listener, "listener");
    listeners.add(l);
    return () -> listeners.remove(l);
  }

  /** Passes {@code token} to every listener; one that throws does not stop the others. */
  public void publish(String token) {
    for (BudgetReleaseFeed.Listener l : listeners) {
      try {
        l.released(token);
      } catch (RuntimeException e) {
        log.warn("budget release listener failed", e);
      }
    }
  }

  public boolean isEmpty() {
    return listeners.isEmpty();
  }
}
