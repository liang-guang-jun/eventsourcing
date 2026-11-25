/**
 * A set of pending `wait()` calls.
 *
 * `notify()` resolves them early; the timeout is a fallback so a wait still observes progress
 * written by another process. The persisted tracking position remains the source of truth.
 */
export class WaiterSet {
  private readonly waiters = new Set<() => void>();

  wait(maxMs: number): Promise<void> {
    return new Promise((resolve) => {
      let done = false;
      const finish = (): void => {
        if (done) return;
        done = true;
        this.waiters.delete(finish);
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(finish, Math.max(1, maxMs));
      this.waiters.add(finish);
    });
  }

  notify(): void {
    for (const finish of [...this.waiters]) {
      finish();
    }
  }
}
