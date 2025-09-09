import { Emitter } from "mitt";

import {
  type MetaNodeEndResultError,
  type MetaNodeEndResultSuccess,
  type MinimumEventTypes,
  isMetaEvent,
} from "../event-types";
import { FanInNode } from "../fan-in-node";
import { FanOutNode } from "../fan-out-node";
import { GraphEvent } from "../graph";

export class JoinNode<
  I extends keyof E & string,
  O extends keyof E & string,
  E extends MinimumEventTypes,
> extends FanInNode<E> {
  constructor(
    fanOutNode: FanOutNode<E>,
    private readonly inputEventType: I,
    private readonly outputEventType: O,
    private readonly reducer: (
      events: Readonly<E[I][]>,
      graph: Readonly<Emitter<GraphEvent<E>>>,
    ) => E[O] | Promise<E[O]>,
    name?: string,
  ) {
    super(fanOutNode, name);
  }

  register(graph: Emitter<GraphEvent<E>>): void {
    graph.on("meta:fan-out:begin", async (event) => {
      if (event.payload.nodeId !== this.fanOutNode.Id) {
        return;
      }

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

      const events: E[I][] = [];
      const invocationId = event.invocationId;
      const batchId = event.batchId;

      await new Promise<void>((resolve) => {
        const collector = (event: GraphEvent<E>[I]): void => {
          if (event.invocationId !== invocationId) {
            return;
          }

          if (event.batchId !== batchId) {
            return;
          }

          events.push(event.payload);
        };

        const onFanOutEnd = (
          event: GraphEvent<E>["meta:fan-out:end"],
        ): void => {
          if (event.invocationId !== invocationId) {
            return;
          }

          if (event.batchId !== batchId) {
            return;
          }

          graph.off(this.inputEventType, collector);
          graph.off("meta:fan-out:end", onFanOutEnd);
          resolve();
        };

        graph.on(this.inputEventType, collector);
        graph.on("meta:fan-out:end", onFanOutEnd);
      });

      try {
        const output = await this.reducer(events, graph);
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
