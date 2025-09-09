import { randomUUID } from "crypto";

import type { MinimumEventTypes } from "./event-types";
import { Node } from "./node";

export abstract class FanOutNode<E extends MinimumEventTypes> extends Node<E> {
  constructor(name?: string) {
    super(name);
  }

  protected nextBatchId(): string {
    return randomUUID();
  }
}
