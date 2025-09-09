import { Emitter } from "mitt";
import { isPromise } from "util/types";

import {
  type MetaNodeEndResultError,
  type MetaNodeEndResultSuccess,
  type MinimumEventTypes,
  isMetaEvent,
} from "../event-types";
import { FanOutNode } from "../fan-out-node";
import { GraphEvent } from "../graph";

export class ForkNode<
  E extends MinimumEventTypes,
  I extends keyof E & string,
  O extends keyof E & string,
> extends FanOutNode<E> {
  constructor(
    private readonly inputEventType: I,
    private readonly outputEventType: O,
    private readonly generator: (
      event: Readonly<E[I]>,
      graph: Readonly<Emitter<GraphEvent<E>>>,
    ) =>
      | Iterable<E[O]>
      | Iterable<Promise<E[O]>>
      | AsyncIterable<E[O]>
      | AsyncIterable<Promise<E[O]>>
      | Promise<Iterable<E[O]>>
      | Promise<Iterable<Promise<E[O]>>>
      | Promise<AsyncIterable<E[O]>>
      | Promise<AsyncIterable<Promise<E[O]>>>,
    name?: string,
  ) {
    super(name);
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

      let result: MetaNodeEndResultSuccess<E[O][]> | MetaNodeEndResultError;

      try {
        const generator = await this.generator(event.payload, graph);
        const iterator =
          Symbol.iterator in generator
            ? generator[Symbol.iterator]()
            : generator[Symbol.asyncIterator]();
        const promises: Promise<E[O]>[] = [];

        for (;;) {
          const result = await iterator.next();

          if (result.done) {
            break;
          }

          if (isPromise(result.value)) promises.push(result.value);
          else promises.push(Promise.resolve(result.value));
        }

        const results = await Promise.all(promises);

        result = {
          status: "success",
          result: results,
        };
      } catch (error: unknown) {
        result = {
          status: "error",
          error,
        };
      }

      if (result.status === "success") {
        const batchId = this.nextBatchId();

        graph.emit("meta:fan-out:begin", {
          invocationId: event.invocationId,
          batchId,
          payload: {
            nodeId: this.id,
          },
        });

        for (const element of result.result) {
          graph.emit(this.outputEventType, {
            invocationId: event.invocationId,
            batchId,
            payload: element,
          });
        }

        graph.emit("meta:fan-out:end", {
          invocationId: event.invocationId,
          batchId,
          payload: {},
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
