import { Application } from "eventsourcing";

/** The leader application: it owns the account event streams. */
export class Ledger extends Application {}
