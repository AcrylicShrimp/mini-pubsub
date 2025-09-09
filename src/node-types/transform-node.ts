import { Emitter } from "mitt";

import {
  type MetaNodeEndResultError,
  type MetaNodeEndResultSuccess,
  type MinimumEventTypes,
  isMetaEvent,
} from "../event-types";
import { type GraphEvent } from "../graph";
import { Node } from "../node";

export class TransformNode<
  I extends keyof E & string,
  O extends keyof E & string,
  E extends MinimumEventTypes,
> extends Node<E> {
  constructor(
    private readonly inputEventType: I,
    private readonly outputEventType: O,
    private readonly handler: (
      event: Readonly<E[I]>,
      graph: Readonly<Emitter<GraphEvent<E>>>,
    ) => E[O] | Promise<E[O]>,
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

      let result: MetaNodeEndResultSuccess<E[O]> | MetaNodeEndResultError;

      try {
        const output = await this.handler(event.payload, graph);
        result = {
          status: "success",
          result: output,
        };
      } catch (error: unknown) {
        result = {
          status: "error",
          error,
        };
      }

      if (result.status === "success") {
        graph.emit(this.outputEventType, {
          invocationId: event.invocationId,
          payload: result.result,
        });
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
