import { randomUUID } from "crypto";
import mitt from "mitt";

import type { AllEventTypes, MinimumEventTypes } from "../graph/event-types";
import type { Node } from "./node";

export type GraphEvent<E extends MinimumEventTypes> = {
  [P in keyof E]: {
    invocationId: string;
    batchId?: string;
    payload: E[P];
  };
};

export class Graph<E extends MinimumEventTypes = AllEventTypes> {
  private readonly graph = mitt<GraphEvent<E>>();

  constructor(...nodes: Node<E>[]) {
    for (const node of nodes) {
      node.register(this.graph);
    }
  }

  register(node: Node<E>): void {
    node.register(this.graph);
  }

  emit(eventType: keyof E, event: E[keyof E]): Promise<void> {
    const invocationId = randomUUID();

    return new Promise((resolve) => {
      let runningNodeCount = 0;

      const nodeBeginListener = (
        event: GraphEvent<E>["meta:node:begin"],
      ): void => {
        if (event.invocationId !== invocationId) {
          return;
        }

        runningNodeCount += 1;
      };

      const nodeEndListener = (event: GraphEvent<E>["meta:node:end"]): void => {
        if (event.invocationId !== invocationId) {
          return;
        }

        runningNodeCount -= 1;

        if (runningNodeCount !== 0) {
          return;
        }

        this.graph.off("meta:node:begin", nodeBeginListener);
        this.graph.off("meta:node:end", nodeEndListener);
        resolve();
      };

      this.graph.on("meta:node:begin", nodeBeginListener);
      this.graph.on("meta:node:end", nodeEndListener);
      this.graph.emit(eventType, {
        invocationId,
        payload: event,
      });

      if (runningNodeCount === 0) {
        this.graph.off("meta:node:begin", nodeBeginListener);
        this.graph.off("meta:node:end", nodeEndListener);
        resolve();
      }
    });
  }
}
