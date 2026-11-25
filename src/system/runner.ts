import type { Application } from "../application/application.js";
import { ConfigurationError, IllegalStateError } from "../domain/errors.js";
import type { Projection } from "../projection/projection.js";
import { ProjectionRunner } from "../projection/runner.js";
import { delay } from "../util/delay.js";
import type { Follower } from "./follower.js";
import type {
  ApplicationConstructor,
  System,
  SystemEdge,
  SystemNode,
  SystemProjection,
} from "./system.js";

export interface RunnerOptions {
  /**
   * Builds an application for a node declared as a *class*.
   *
   * Optional when every node is already an instance.
   */
  readonly createApplication?: (ctor: ApplicationConstructor) => Application | Promise<Application>;
  readonly pollIntervalMs?: number;
  readonly runnerLock?: boolean;
  readonly closeApplications?: boolean;
  readonly signal?: AbortSignal;
  readonly onError?: (error: unknown, applicationName: string) => void;
}

function isConstructor(node: SystemNode): node is ApplicationConstructor {
  return typeof node === "function";
}

/**
 * Single-process runner for a System.
 *
 * Leaders notify followers in-process immediately after commit. Polling is the
 * fallback for missed notifications and for restart recovery.
 */
export class SingleThreadedRunner {
  private readonly options: RunnerOptions;
  private readonly controller = new AbortController();
  private readonly signal: AbortSignal;
  private readonly apps = new Map<SystemNode, Application>();
  private readonly loops: Promise<void>[] = [];
  private readonly locks: Array<() => Promise<void>> = [];
  private readonly projections = new Map<Projection, ProjectionRunner>();
  private started = false;

  constructor(
    private readonly system: System,
    options: RunnerOptions,
  ) {
    this.options = options;
    this.signal = options.signal
      ? AbortSignal.any([options.signal, this.controller.signal])
      : this.controller.signal;
  }

  async start(): Promise<void> {
    if (this.started) {
      throw new IllegalStateError("Runner already started");
    }
    this.started = true;

    try {
      for (const node of this.system.nodes) {
        this.apps.set(node, await this.resolve(node));
      }
      this.assertUniqueNames();

      for (const edge of this.system.edges) {
        const leader = this.resolveApp(edge.leader);
        const follower = this.resolveApp(edge.follower) as Follower;
        leader.lead(follower);
        follower.follow({
          name: leader.name,
          log: leader.notificationLog,
          mapper: leader.mapper,
        });
      }

      if (this.options.runnerLock ?? true) {
        for (const edge of this.system.edges) {
          const follower = this.resolveApp(edge.follower);
          if (follower.persistence.acquireLock) {
            this.locks.push(
              await follower.persistence.acquireLock(
                `runner:${follower.name}:${this.resolveApp(edge.leader).name}`,
              ),
            );
          }
        }
      }

      for (const spec of this.system.projections) {
        this.projections.set(spec.projection, await this.startProjection(spec));
      }

      for (const edge of this.system.edges) {
        this.loops.push(this.pollLoop(edge));
      }
    } catch (error) {
      await this.stop();
      throw error;
    }
  }

  async stop(): Promise<void> {
    this.controller.abort();
    await Promise.allSettled(this.loops);
    this.loops.length = 0;

    await Promise.allSettled([...this.projections.values()].map((runner) => runner.stop()));
    this.projections.clear();

    for (const release of this.locks.reverse()) {
      try {
        await release();
      } catch {
        // Ignore lock release failures during shutdown.
      }
    }
    this.locks.length = 0;

    if (this.options.closeApplications ?? true) {
      const persistences = new Set([...this.apps.values()].map((app) => app.persistence));
      await Promise.allSettled([...persistences].map((persistence) => persistence.close()));
    }

    this.started = false;
  }

  /**
   * Returns the application bound to a system node.
   *
   * Overloaded so `runner.get(Orders)` still yields `Orders` (not the base `Application`),
   * while `runner.get(instance)` accepts an instance declared in the system.
   */
  get<T extends Application>(ctor: new (...args: any[]) => T): T;
  get<T extends Application>(instance: Application): T;
  get<T extends Application>(node: SystemNode): T {
    return this.resolveApp(node) as T;
  }

  /** The live projection runner declared in the system. */
  getProjection(projection: Projection): ProjectionRunner {
    const runner = this.projections.get(projection);
    if (!runner) {
      throw new ConfigurationError(
        `Projection "${projection.name}" is not part of this runner; declare it in SystemOptions.projections`,
      );
    }
    return runner;
  }

  /**
   * Application names identify leaders, and tracking names identify persisted positions. Two
   * nodes sharing either would silently share state, so fail at startup instead.
   */
  private assertUniqueNames(): void {
    const appNames = new Map<string, SystemNode>();
    for (const [node, app] of this.apps) {
      const previous = appNames.get(app.name);
      if (previous !== undefined && previous !== node) {
        throw new ConfigurationError(`Duplicate application name "${app.name}" in the system`);
      }
      appNames.set(app.name, node);
    }

    const trackingNames = new Map<string, string>();
    const claim = (name: string, owner: string): void => {
      const existing = trackingNames.get(name);
      if (existing !== undefined) {
        throw new ConfigurationError(
          `Tracking position "${name}" is shared by ${existing} and ${owner}`,
        );
      }
      trackingNames.set(name, owner);
    };

    for (const edge of this.system.edges) {
      const follower = this.resolveApp(edge.follower) as Follower;
      const leader = this.resolveApp(edge.leader);
      claim(follower.trackingName(leader.name), `${follower.name}:${leader.name}`);
    }
    for (const spec of this.system.projections) {
      claim(spec.projection.name, `projection "${spec.projection.name}"`);
    }
  }

  private async startProjection(spec: SystemProjection): Promise<ProjectionRunner> {
    const source = this.resolveApp(spec.source);
    const runner = new ProjectionRunner(spec.projection, {
      source: {
        notificationLog: source.notificationLog,
        mapper: source.mapper,
        persistence: source.persistence,
      },
      ...(spec.persistence !== undefined ? { persistence: spec.persistence } : {}),
      ...(spec.startFrom !== undefined ? { startFrom: spec.startFrom } : {}),
      ...(spec.pollIntervalMs !== undefined ? { pollIntervalMs: spec.pollIntervalMs } : {}),
      ...(spec.batchSize !== undefined ? { batchSize: spec.batchSize } : {}),
      ...(spec.topics !== undefined ? { topics: spec.topics } : {}),
      ...(spec.onError !== undefined ? { onError: spec.onError } : {}),
      ...(spec.onPoison !== undefined ? { onPoison: spec.onPoison } : {}),
      ...(spec.maxAttempts !== undefined ? { maxAttempts: spec.maxAttempts } : {}),
      ...(this.options.signal !== undefined ? { signal: this.options.signal } : {}),
    });
    // `start()` resolves after the tracking position is known and the loop is launched.
    await runner.start();
    return runner;
  }

  /** Internal lookup used by the polling loops, which iterate over `SystemNode` values. */
  private resolveApp(node: SystemNode): Application {
    // Exact node first (works for instances), then a class/instance cross-lookup so callers
    // may name either form regardless of how the system was declared.
    const direct = this.apps.get(node);
    if (direct !== undefined) {
      return direct;
    }

    const ctor = isConstructor(node) ? node : (node.constructor as ApplicationConstructor);
    for (const [key, app] of this.apps) {
      const keyCtor = isConstructor(key) ? key : (key.constructor as ApplicationConstructor);
      if (keyCtor === ctor) {
        return app;
      }
    }

    throw new ConfigurationError(`Application "${ctor.name}" is not part of this runner`);
  }

  /** Instances are used as-is; classes need the `createApplication` factory. */
  private async resolve(node: SystemNode): Promise<Application> {
    if (!isConstructor(node)) {
      return node;
    }
    if (this.options.createApplication === undefined) {
      throw new ConfigurationError(
        `System node "${node.name}" is a class; pass \`createApplication\` to the runner or ` +
          "declare the system with application instances",
      );
    }
    return this.options.createApplication(node);
  }

  private async pollLoop(edge: SystemEdge): Promise<void> {
    const leader = this.resolveApp(edge.leader);
    const follower = this.resolveApp(edge.follower) as Follower;
    const pollIntervalMs = this.options.pollIntervalMs ?? 500;

    while (!this.signal.aborted) {
      try {
        await follower.pullAndProcess(leader.name);
      } catch (error) {
        if (this.signal.aborted) {
          break;
        }
        this.options.onError?.(error, follower.name);
      }
      await delay(pollIntervalMs, this.signal);
    }
  }
}
