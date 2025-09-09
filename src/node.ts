import { randomUUID } from "crypto";
import { Emitter } from "mitt";

import type { MinimumEventTypes } from "./event-types";
import type { GraphEvent } from "./graph";

export abstract class Node<E extends MinimumEventTypes> {
  protected readonly id = randomUUID();

  constructor(private readonly name?: string) {}

  public get Id(): string {
    return this.id;
  }

  public get Name(): string | undefined {
    return this.name;
  }

  abstract register(graph: Emitter<GraphEvent<E>>): void;
}
