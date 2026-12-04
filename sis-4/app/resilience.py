import logging
import time

log = logging.getLogger("resilience")


class Unavailable(Exception):
    """A dependency is down or too slow. The API answers 503 / UNAVAILABLE, the client retries."""


class CircuitOpen(Unavailable):
    pass


class CircuitBreaker:
    """Opens after `threshold` failures in a row, then fails fast for `reset_after` seconds.

    After that one call is let through as a probe (half-open): success closes the circuit,
    failure keeps it open for another `reset_after`. A probe that never reports back
    (cancelled by a deadline) does not get stuck: the next one goes through after `reset_after`.
    ponytail: consecutive failures only, so 50% errors never open it; a sliding-window failure rate if that matters.
    """

    def __init__(self, name: str, threshold: int, reset_after: float) -> None:
        self.name = name
        self.threshold = threshold
        self.reset_after = reset_after
        self.failures = 0
        self.opened_at = 0.0

    @property
    def state(self) -> str:
        return "open" if self.failures >= self.threshold else "closed"

    def allow(self) -> bool:
        if self.failures < self.threshold:
            return True
        now = time.monotonic()
        if now - self.opened_at < self.reset_after:
            return False
        self.opened_at = now
        return True

    def check(self) -> None:
        if not self.allow():
            raise CircuitOpen(f"{self.name} circuit is open")

    def success(self) -> None:
        if self.failures >= self.threshold:
            log.warning("%s circuit closed", self.name)
        self.failures = 0

    def failure(self, reason: str = "") -> None:
        self.failures += 1
        if self.failures >= self.threshold:
            if self.failures == self.threshold:
                log.warning("%s circuit opened after %s failures, last: %s", self.name, self.threshold, reason)
            self.opened_at = time.monotonic()


if __name__ == "__main__":
    breaker = CircuitBreaker("demo", threshold=2, reset_after=0.05)
    breaker.failure()
    assert breaker.allow()
    breaker.failure()
    assert not breaker.allow(), "open after threshold"
    time.sleep(0.06)
    assert breaker.allow(), "one probe after reset_after"
    assert not breaker.allow(), "only one probe"
    breaker.failure()
    assert not breaker.allow(), "failed probe keeps it open"
    time.sleep(0.06)
    assert breaker.allow()
    breaker.success()
    assert breaker.state == "closed" and breaker.allow()
    print("ok")
