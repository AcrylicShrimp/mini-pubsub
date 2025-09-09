import type { MinimumEventTypes } from "./event-types";
import type { FanOutNode } from "./fan-out-node";
import { Node } from "./node";

export abstract class FanInNode<E extends MinimumEventTypes> extends Node<E> {
  constructor(
    protected readonly fanOutNode: FanOutNode<E>,
    name?: string,
  ) {
    super(name);
  }
}
