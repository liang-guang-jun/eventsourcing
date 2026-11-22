import type { Application } from "../application/application.js";
import { ConfigurationError } from "../domain/errors.js";
import { Follower } from "./follower.js";

export type ApplicationConstructor = new (...args: any[]) => Application;

/**
 * A system node: either an application *class* (instantiated by the runner) or a ready
 * *instance* (useful when the process already owns its applications and persistence).
 */
export type SystemNode = ApplicationConstructor | Application;

export interface SystemOptions {
  readonly pipes: ReadonlyArray<ReadonlyArray<SystemNode>>;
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
    this.selfContained = this.nodes.every((node) => !isConstructor(node));
  }
}
