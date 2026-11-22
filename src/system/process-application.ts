import { dispatch } from "../domain/handlers.js";
import type { DomainEvent } from "../domain/types.js";
import type { ProcessingContext } from "../application/processing.js";
import { Follower } from "./follower.js";

/**
 * An application that both follows upstream applications and leads
 * downstream applications.
 *
 * Policies may be implemented by overriding policy(), or by using @on()
 * methods on the class.
 */
export abstract class ProcessApplication extends Follower {
  protected policy(event: DomainEvent, context: ProcessingContext): Promise<void> | void {
    return dispatch(this, event, context) as Promise<void> | void;
  }
}
