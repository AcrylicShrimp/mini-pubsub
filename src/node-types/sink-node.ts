import { Emitter } from "mitt";

import {
  type MetaNodeEndResultError,
  type MetaNodeEndResultSuccess,
  MinimumEventTypes,
  isMetaEvent,
} from "../event-types";
import { GraphEvent } from "../graph";
import { Node } from "../node";

export class SinkNode<
  I extends keyof E & string,
  E extends MinimumEventTypes,
> extends Node<E> {
  constructor(
    private readonly inputEventType: I,
    private readonly handler: (
      event: Readonly<E[I]>,
      graph: Readonly<Emitter<GraphEvent<E>>>,
    ) => void | Promise<void>,
  ) {
    super();
  }

  register(graph: Emitter<GraphEvent<E>>): void {
    graph.on(this.inputEventType, async (event) => {
      const startedAt = new Date();

      if (!isMetaEvent(this.inputEventType)) {
        graph.emit("meta:node:begin", {
          invocationId: event.invocationId,
          payload: {
            invocationId: event.invocationId,
            nodeId: this.id,
            eventType: this.inputEventType,
            parameters: event.payload,
            startedAt,
          },
        });
      }

      let result: MetaNodeEndResultSuccess | MetaNodeEndResultError;

      try {
        await this.handler(event.payload, graph);
        result = {
          status: "success",
          result: undefined,
        };
      } catch (error: unknown) {
        result = {
          status: "error",
          error,
        };
      }

      if (!isMetaEvent(this.inputEventType)) {
        const endedAt = new Date();
        const durationInMs = endedAt.getTime() - startedAt.getTime();
        graph.emit("meta:node:end", {
          invocationId: event.invocationId,
          payload: {
            invocationId: event.invocationId,
            nodeId: this.id,
            eventType: this.inputEventType,
            parameters: event.payload,
            startedAt,
            endedAt,
            durationInMs,
            result,
          },
        });
      }
    });
  }
}
