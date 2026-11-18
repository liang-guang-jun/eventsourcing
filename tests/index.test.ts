import { describe, expect, it } from "vitest";
import { VERSION } from "../src/index.js";

describe("Event Sourcing Framework", () => {
  it("should export the correct version", () => {
    expect(VERSION).toBe("0.1.0");
  });
});
