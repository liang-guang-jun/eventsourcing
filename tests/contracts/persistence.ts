import { describe, expect, it, afterEach, beforeEach } from "vitest";
import { ConcurrencyError } from "../../src/domain/errors.js";
import type { Persistence, StoredEvent, Tracking } from "../../src/persistence/types.js";

const encoder = new TextEncoder();

function event(
  originatorId: string,
  originatorVersion: number,
  topic = "test.Event",
  state = `${originatorId}:${originatorVersion}`,
): StoredEvent {
  return {
    originatorId,
    originatorVersion,
    topic,
    state: encoder.encode(state),
  };
}

function decode(event: StoredEvent): string {
  return new TextDecoder().decode(event.state);
}

export interface PersistenceContractOptions {
  readonly create: () => Promise<Persistence>;
  readonly dispose?: (persistence: Persistence) => Promise<void>;
}

export function runPersistenceContract(name: string, options: PersistenceContractOptions): void {
  describe(name, () => {
    let persistence: Persistence;

    beforeEach(async () => {
      persistence = await options.create();
    });

    afterEach(async () => {
      if (options.dispose) {
        await options.dispose(persistence);
      } else {
        await persistence.close();
      }
    });

    it("appends and reads a stream in version order", async () => {
      const result = await persistence.append([event("a", 1), event("a", 2), event("a", 3)]);

      expect(result.tracking).toBe("not-applicable");
      expect(result.notificationIds).toHaveLength(3);
      expect(result.notificationIds[0]).toBeLessThan(result.notificationIds[1]!);

      const stream = await persistence.read("a");
      expect(stream.map((item) => item.originatorVersion)).toEqual([1, 2, 3]);
      expect(decode(stream[1]!)).toBe("a:2");
    });

    it("supports gt, lte, desc and limit", async () => {
      await persistence.append([event("a", 1), event("a", 2), event("a", 3), event("a", 4)]);

      expect(
        (await persistence.read("a", { gt: 1, lte: 3 })).map((item) => item.originatorVersion),
      ).toEqual([2, 3]);

      expect(
        (await persistence.read("a", { desc: true, limit: 2 })).map(
          (item) => item.originatorVersion,
        ),
      ).toEqual([4, 3]);
    });

    it("returns an empty array for an unknown stream", async () => {
      expect(await persistence.read("missing")).toEqual([]);
    });

    it("assigns monotonic notification ids across streams", async () => {
      const first = await persistence.append([event("a", 1), event("b", 1)]);
      const second = await persistence.append([event("a", 2)]);

      expect(first.notificationIds).toHaveLength(2);
      expect(second.notificationIds[0]).toBeGreaterThan(first.notificationIds[1]!);
      expect(await persistence.maxNotificationId()).toBe(second.notificationIds[0]);
    });

    it("selects notifications with start, stop, limit and topics", async () => {
      await persistence.append([
        event("a", 1, "topic.A"),
        event("a", 2, "topic.B"),
        event("a", 3, "topic.A"),
        event("a", 4, "topic.C"),
      ]);

      const all = await persistence.notifications({ limit: 10 });
      expect(all.map((item) => item.originatorVersion)).toEqual([1, 2, 3, 4]);

      const fromSecond = await persistence.notifications({
        start: all[1]!.id,
        limit: 10,
      });
      expect(fromSecond.map((item) => item.originatorVersion)).toEqual([2, 3, 4]);

      const afterSecond = await persistence.notifications({
        start: all[1]!.id,
        limit: 10,
        inclusiveOfStart: false,
      });
      expect(afterSecond.map((item) => item.originatorVersion)).toEqual([3, 4]);

      const stopped = await persistence.notifications({
        start: all[0]!.id,
        stop: all[2]!.id,
        limit: 10,
      });
      expect(stopped.map((item) => item.originatorVersion)).toEqual([1, 2, 3]);

      const onlyA = await persistence.notifications({
        limit: 10,
        topics: ["topic.A"],
      });
      expect(onlyA.map((item) => item.originatorVersion)).toEqual([1, 3]);
    });

    it("records and advances tracking", async () => {
      const first = await persistence.append([event("a", 1)]);
      const tracking: Tracking = {
        applicationName: "downstream",
        notificationId: first.notificationIds[0]!,
      };

      expect(await persistence.maxTrackingId("downstream")).toBeNull();
      const result = await persistence.append([event("a", 2)], { tracking });
      expect(result.tracking).toBe("recorded");
      expect(await persistence.maxTrackingId("downstream")).toBe(tracking.notificationId);
    });

    it("treats duplicate tracking as already processed", async () => {
      const first = await persistence.append([event("a", 1)]);
      const tracking: Tracking = {
        applicationName: "downstream",
        notificationId: first.notificationIds[0]!,
      };

      await persistence.append([event("a", 2)], { tracking });
      const duplicate = await persistence.append([event("a", 3)], { tracking });

      expect(duplicate.tracking).toBe("already-processed");
      expect(duplicate.notificationIds).toEqual([]);
      expect((await persistence.read("a")).map((item) => item.originatorVersion)).toEqual([1, 2]);
    });

    it("records tracking without new events", async () => {
      const first = await persistence.append([event("a", 1)]);
      const result = await persistence.append([], {
        tracking: {
          applicationName: "downstream",
          notificationId: first.notificationIds[0]!,
        },
      });

      expect(result.tracking).toBe("recorded");
      expect(result.notificationIds).toEqual([]);
      expect(await persistence.maxTrackingId("downstream")).toBe(first.notificationIds[0]);
    });

    it("rejects a conflicting aggregate version", async () => {
      await persistence.append([event("a", 1), event("a", 2)]);
      await expect(persistence.append([event("a", 2)])).rejects.toBeInstanceOf(ConcurrencyError);
    });

    it("reports the conflicting event in a multi-event batch and rolls the batch back", async () => {
      await persistence.append([event("a", 1), event("a", 2)]);

      const error = await persistence
        .append([event("b", 1), event("a", 3), event("a", 2)])
        .catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(ConcurrencyError);
      expect((error as ConcurrencyError).streamId).toBe("a");
      expect((error as ConcurrencyError).expectedVersion).toBe(2);
      // The unrelated stream in the same batch must not have committed.
      expect(await persistence.read("b")).toEqual([]);
    });

    it("stores and reads snapshots", async () => {
      await persistence.appendSnapshots([
        event("a", 1, "snapshot"),
        event("a", 5, "snapshot"),
        event("a", 3, "snapshot"),
      ]);

      expect(
        (await persistence.readSnapshots("a", { desc: true, limit: 1 })).map(
          (item) => item.originatorVersion,
        ),
      ).toEqual([5]);

      expect(
        (await persistence.readSnapshots("a", { lte: 4, desc: true })).map(
          (item) => item.originatorVersion,
        ),
      ).toEqual([3, 1]);
    });

    it("upserts a batch of snapshots with last-write-wins", async () => {
      await persistence.appendSnapshots([
        event("a", 1, "snapshot", "first"),
        event("a", 1, "snapshot", "second"),
        event("a", 2, "snapshot", "third"),
      ]);

      const snapshots = await persistence.readSnapshots("a");
      expect(snapshots.map((item) => item.originatorVersion)).toEqual([1, 2]);
      expect(decode(snapshots[0]!)).toBe("second");
      expect(decode(snapshots[1]!)).toBe("third");
    });

    it("appends events inside an existing transaction", async () => {
      const result = await persistence.transaction((tx) => tx.append([event("tx", 1)]));

      expect(result.notificationIds).toHaveLength(1);
      expect((await persistence.read("tx")).map((item) => item.originatorVersion)).toEqual([1]);
    });

    it("rolls back events appended in a failed transaction", async () => {
      await expect(
        persistence.transaction(async (tx) => {
          await tx.append([event("tx", 1)]);
          throw new Error("boom");
        }),
      ).rejects.toThrow("boom");

      expect(await persistence.read("tx")).toEqual([]);
      expect(await persistence.maxNotificationId()).toBe(0);
    });

    it("commits tracking inside a transaction", async () => {
      const first = await persistence.append([event("a", 1)]);
      const advanced = await persistence.transaction(async (tx) =>
        tx.recordTracking({
          applicationName: "projection",
          notificationId: first.notificationIds[0]!,
        }),
      );

      expect(advanced).toBe(true);
      expect(await persistence.maxTrackingId("projection")).toBe(first.notificationIds[0]);
    });

    it("rolls tracking back when a transaction throws", async () => {
      const first = await persistence.append([event("a", 1)]);
      await expect(
        persistence.transaction(async (tx) => {
          await tx.recordTracking({
            applicationName: "projection",
            notificationId: first.notificationIds[0]!,
          });
          throw new Error("rollback");
        }),
      ).rejects.toThrow("rollback");

      expect(await persistence.maxTrackingId("projection")).toBeNull();
    });

    it("finds the maximum notification id for topics", async () => {
      await persistence.append([
        event("a", 1, "topic.A"),
        event("a", 2, "topic.B"),
        event("a", 3, "topic.A"),
      ]);

      expect(await persistence.maxNotificationId({ topics: ["topic.A"] })).toBe(3);
      expect(await persistence.maxNotificationId({ topics: ["topic.B"] })).toBe(2);
      expect(await persistence.maxNotificationId({ topics: ["topic.C"] })).toBe(0);
    });

    it("wakes subscribers after a commit, not after a rollback", async () => {
      let wakes = 0;
      const unsubscribe = await persistence.subscribe?.(() => {
        wakes += 1;
      });

      await persistence.append([event("a", 1)]);
      expect(wakes).toBe(1);

      await expect(
        persistence.transaction(async (tx) => {
          await tx.append([event("a", 2)]);
          throw new Error("rollback");
        }),
      ).rejects.toThrow("rollback");
      expect(wakes).toBe(1);

      await unsubscribe?.();
      await persistence.append([event("b", 1)]);
      expect(wakes).toBe(1);
    });

    it("collapses a retried commit into the original rows", async () => {
      const first = await persistence.append([event("a", 1), event("a", 2)], {
        commitId: "cmd-1",
      });
      expect(first.notificationIds).toHaveLength(2);

      // The same command arrives again: it must return the original ids, not append.
      const retry = await persistence.append([event("a", 1), event("a", 2)], {
        commitId: "cmd-1",
      });

      expect(retry.notificationIds).toEqual(first.notificationIds);
      expect(await persistence.read("a")).toHaveLength(2);
      expect(await persistence.maxNotificationId()).toBe(first.notificationIds[1]);
    });

    it("keeps distinct commit ids as distinct commits", async () => {
      await persistence.append([event("a", 1)], { commitId: "cmd-a" });
      await persistence.append([event("a", 2)], { commitId: "cmd-b" });

      expect(await persistence.read("a")).toHaveLength(2);
    });
  });
}
