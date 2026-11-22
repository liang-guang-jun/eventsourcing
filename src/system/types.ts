import type { Recording } from "../persistence/types.js";

export interface RecordingEvent {
  readonly leaderName: string;
  readonly recordings: readonly Recording[];
  readonly previousMaxNotificationId: number;
}
