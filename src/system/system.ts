import type { Application } from "../application/application.js";
import { ConfigurationError } from "../domain/errors.js";
import type { Persistence } from "../persistence/types.js";
import type { Projection } from "../projection/projection.js";
import type { PoisonDecision, ProjectionFailure, ProjectionStart } from "../projection/runner.js";
import { Follower } from "./follower.js";

export type ApplicationConstructor = new (...args: any[]) => Application;

/**
 * A system node: either an application *class* (instantiated by the runner) or a ready
 * *instance* (useful when the process already owns its applications and persistence).
 */
export type SystemNode = ApplicationConstructor | Application;

/**
 * A read model in the system topology.
 *
 * Declaring projections here makes them first-class: the runner starts and stops them with the
 * applications, and `getProjection()` hands back the live runner for `waitFor()`.
 */
export interface SystemProjection {
  readonly projection: Projection;
  /** The application whose notification log this projection consumes. */
  readonly source: SystemNode;
  readonly persistence?: Persistence;
  readonly startFrom?: ProjectionStart;
  readonly pollIntervalMs?: number;
  readonly batchSize?: number;
  readonly topics?: readonly string[];
  readonly onError?: (error: unknown, projectionName: string) => void;
  readonly onPoison?: (
    error: unknown,
    failure: ProjectionFailure,
  ) => PoisonDecision | Promise<PoisonDecision>;
  readonly maxAttempts?: number;
}

export interface SystemOptions {
  readonly pipes: ReadonlyArray<ReadonlyArray<SystemNode>>;
  readonly projections?: readonly SystemProjection[];
}

export interface SystemEdge {
  readonly leader: SystemNode;
  readonly follower: SystemNode;
}

function isConstructor(node: SystemNode): node is ApplicationConstructor {
  return typeof node === "function";
}

function labelOf(node: SystemNode): string {
  return isConstructor(node) ? node.name : node.name;
}

/**
 * A class and an instance of that same class are different object identities but the same
 * logical application. Declaring both in one system would create two runners for one app.
 */
function assertNoMixedIdentities(nodes: ReadonlySet<SystemNode>): void {
  const ctors = new Set<ApplicationConstructor>();
  for (const node of nodes) {
    if (isConstructor(node)) {
      ctors.add(node);
    }
  }
  for (const node of nodes) {
    if (!isConstructor(node) && ctors.has(node.constructor as ApplicationConstructor)) {
      throw new ConfigurationError(
        `Application "${labelOf(node)}" is declared both as a class and as an instance`,
      );
    }
  }
}

/** `pipes` is documented as a DAG; reject a cycle instead of creating feedback loops. */
function assertAcyclic(edges: ReadonlyArray<SystemEdge>): void {
  const outgoing = new Map<SystemNode, SystemNode[]>();
  for (const edge of edges) {
    const list = outgoing.get(edge.leader) ?? [];
    list.push(edge.follower);
    outgoing.set(edge.leader, list);
  }

  const visiting = new Set<SystemNode>();
  const done = new Set<SystemNode>();

  const visit = (node: SystemNode, path: SystemNode[]): void => {
    if (done.has(node)) return;
    if (visiting.has(node)) {
      const cycle = [...path.slice(path.indexOf(node)), node].map(labelOf).join(" -> ");
      throw new ConfigurationError(`System pipes must be acyclic: ${cycle}`);
    }
    visiting.add(node);
    for (const next of outgoing.get(node) ?? []) {
      visit(next, [...path, node]);
    }
    visiting.delete(node);
    done.add(node);
  };

  for (const node of outgoing.keys()) {
    visit(node, []);
  }
}

/**
 * Declares a DAG of applications.
 *
 * Each pipe is a sequence: [A, B, C] means A leads B and B leads C.
 *
 * Nodes may be classes or instances, but a pipe must not mix the two: a class needs a
 * `createApplication` factory in the runner, while an instance is used as-is.
 */
export class System {
  readonly edges: ReadonlyArray<SystemEdge>;
  readonly nodes: ReadonlyArray<SystemNode>;
  readonly leaders: ReadonlyArray<SystemNode>;
  readonly followers: ReadonlyArray<SystemNode>;
  readonly processors: ReadonlyArray<SystemNode>;
  readonly singles: ReadonlyArray<SystemNode>;
  readonly projections: ReadonlyArray<SystemProjection>;

  /** True when every node is an instance, so no factory is needed to run the system. */
  readonly selfContained: boolean;

  constructor(options: SystemOptions) {
    const edges: SystemEdge[] = [];
    const nodes = new Set<SystemNode>();

    for (const pipe of options.pipes) {
      if (pipe.length === 0) {
        throw new ConfigurationError("A system pipe must contain at least one application");
      }

      const classes = pipe.filter(isConstructor).length;
      if (classes !== 0 && classes !== pipe.length) {
        throw new ConfigurationError(
          `A system pipe must not mix application classes and instances: [${pipe
            .map(labelOf)
            .join(", ")}]`,
        );
      }

      for (const ctor of pipe) {
        nodes.add(ctor);
      }
      for (let index = 0; index < pipe.length - 1; index += 1) {
        const leader = pipe[index]!;
        const follower = pipe[index + 1]!;
        if (!edges.some((edge) => edge.leader === leader && edge.follower === follower)) {
          edges.push({ leader, follower });
        }
      }
    }

    for (const edge of edges) {
      const follower = edge.follower;
      const prototype = isConstructor(follower)
        ? follower.prototype
        : Object.getPrototypeOf(follower);
      if (!(prototype instanceof Follower)) {
        throw new ConfigurationError(
          `Application "${labelOf(follower)}" must extend Follower to be used as a follower`,
        );
      }
    }

    assertNoMixedIdentities(nodes);
    assertAcyclic(edges);

    const hasOutgoing = new Set<SystemNode>();
    const hasIncoming = new Set<SystemNode>();
    for (const edge of edges) {
      hasOutgoing.add(edge.leader);
      hasIncoming.add(edge.follower);
    }

    this.edges = edges;
    this.nodes = [...nodes];
    this.leaders = this.nodes.filter((node) => hasOutgoing.has(node) && !hasIncoming.has(node));
    this.followers = this.nodes.filter((node) => hasIncoming.has(node) && !hasOutgoing.has(node));
    this.processors = this.nodes.filter((node) => hasIncoming.has(node) && hasOutgoing.has(node));
    this.singles = this.nodes.filter((node) => !hasIncoming.has(node) && !hasOutgoing.has(node));
    this.projections = options.projections ?? [];
    this.selfContained = this.nodes.every((node) => !isConstructor(node));
  }
}
