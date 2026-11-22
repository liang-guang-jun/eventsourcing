import { defineCreatedEvent, defineEvent, type EventType } from "./types.js";

const generated = new Map<string, EventType<any>>();

export function getOrCreateEventType(topic: string, created = false): EventType<any> {
  let type = generated.get(topic);
  if (!type) {
    type = created ? defineCreatedEvent(topic) : defineEvent(topic);
    generated.set(topic, type);
  }
  return type;
}

export function generatedEventType(topic: string): EventType<any> | undefined {
  return generated.get(topic);
}
