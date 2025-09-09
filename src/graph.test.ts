import { beforeEach, describe, expect, it, vi } from "vitest";

import type {
  MetaFanOutBeginEvent,
  MetaFanOutEndEvent,
  MetaNodeBeginEvent,
  MetaNodeEndEvent,
} from "./event-types";
import { Graph } from "./graph";
import { ForkNode, JoinNode, SinkNode, TransformNode } from "./node-types";

type TestEventTypes = {
  "meta:node:begin": MetaNodeBeginEvent;
  "meta:node:end": MetaNodeEndEvent;
  "meta:fan-out:begin": MetaFanOutBeginEvent;
  "meta:fan-out:end": MetaFanOutEndEvent;
  "test:start": string;
  "test:transform": string;
  "test:sink": string;
  "test:fork": string;
  "test:join": string;
  "test:number": number;
  "test:object": { id: string; value: number };
  "test:array": string[];
  "test:error": string;
};

describe("Graph", () => {
  let graph: Graph<TestEventTypes>;

  beforeEach(() => {
    graph = new Graph<TestEventTypes>();
  });

  describe("TransformNode", () => {
    it("should transform events synchronously", async () => {
      const mockHandler = vi.fn((data: string) => data.toUpperCase());
      const transformNode = new TransformNode<
        "test:start",
        "test:transform",
        TestEventTypes
      >("test:start", "test:transform", mockHandler);

      let result: string | undefined;
      const sinkNode = new SinkNode<"test:transform", TestEventTypes>(
        "test:transform",
        (data) => {
          result = data;
        },
      );

      graph.register(transformNode);
      graph.register(sinkNode);

      await graph.emit("test:start", "hello");

      expect(mockHandler).toHaveBeenCalledWith("hello", expect.anything());
      expect(result).toBe("HELLO");
    });

    it("should transform events asynchronously", async () => {
      const mockHandler = vi.fn(async (data: string) => {
        await new Promise((resolve) => setTimeout(resolve, 10));
        return data.toUpperCase();
      });
      const transformNode = new TransformNode<
        "test:start",
        "test:transform",
        TestEventTypes
      >("test:start", "test:transform", mockHandler);

      let result: string | undefined;
      const sinkNode = new SinkNode<"test:transform", TestEventTypes>(
        "test:transform",
        (data) => {
          result = data;
        },
      );

      graph.register(transformNode);
      graph.register(sinkNode);

      await graph.emit("test:start", "async");

      expect(mockHandler).toHaveBeenCalledWith("async", expect.anything());
      expect(result).toBe("ASYNC");
    });

    it("should handle transformation errors", async () => {
      const error = new Error("Transform failed");
      const mockHandler = vi.fn(() => {
        throw error;
      });
      const transformNode = new TransformNode<
        "test:start",
        "test:transform",
        TestEventTypes
      >("test:start", "test:transform", mockHandler);

      let transformResult: string | undefined;
      let errorEvent: any;

      const sinkNode = new SinkNode<"test:transform", TestEventTypes>(
        "test:transform",
        (data) => {
          transformResult = data;
        },
      );

      const errorSinkNode = new SinkNode<"meta:node:end", TestEventTypes>(
        "meta:node:end",
        (event) => {
          if (event.result.status === "error") {
            errorEvent = event;
          }
        },
      );

      graph.register(transformNode);
      graph.register(sinkNode);
      graph.register(errorSinkNode);

      await graph.emit("test:start", "fail");

      expect(mockHandler).toHaveBeenCalledWith("fail", expect.anything());
      expect(transformResult).toBeUndefined();
      expect(errorEvent).toBeDefined();
      expect(errorEvent.result.error).toBe(error);
    });

    it("should handle different data types", async () => {
      const numberTransform = new TransformNode<
        "test:number",
        "test:transform",
        TestEventTypes
      >("test:number", "test:transform", (n: number) => (n * 2).toString());
      const objectTransform = new TransformNode<
        "test:object",
        "test:transform",
        TestEventTypes
      >(
        "test:object",
        "test:transform",
        (obj: { id: string; value: number }) => `${obj.id}: ${obj.value}`,
      );

      let numberResult: string | undefined;
      let objectResult: string | undefined;

      const sinkNode = new SinkNode<"test:transform", TestEventTypes>(
        "test:transform",
        (data) => {
          if (typeof data === "string" && data.includes(":")) {
            objectResult = data;
          } else {
            numberResult = data;
          }
        },
      );

      graph.register(numberTransform);
      graph.register(objectTransform);
      graph.register(sinkNode);

      await graph.emit("test:number", 21);
      await graph.emit("test:object", { id: "test", value: 42 });

      expect(numberResult).toBe("42");
      expect(objectResult).toBe("test: 42");
    });
  });

  describe("SinkNode", () => {
    it("should execute side effects without output", async () => {
      const mockHandler = vi.fn();
      const sinkNode = new SinkNode<"test:start", TestEventTypes>(
        "test:start",
        mockHandler,
      );

      graph.register(sinkNode);

      await graph.emit("test:start", "test data");

      expect(mockHandler).toHaveBeenCalledWith("test data", expect.anything());
    });

    it("should handle async side effects", async () => {
      const mockHandler = vi.fn(async (_data: string) => {
        await new Promise((resolve) => setTimeout(resolve, 10));
      });
      const sinkNode = new SinkNode<"test:start", TestEventTypes>(
        "test:start",
        mockHandler,
      );

      graph.register(sinkNode);

      await graph.emit("test:start", "async sink");

      expect(mockHandler).toHaveBeenCalledWith("async sink", expect.anything());
    });

    it("should handle sink errors", async () => {
      const error = new Error("Sink failed");
      const mockHandler = vi.fn(() => {
        throw error;
      });
      const sinkNode = new SinkNode<"test:start", TestEventTypes>(
        "test:start",
        mockHandler,
      );

      let errorEvent: any;
      const errorSinkNode = new SinkNode<"meta:node:end", TestEventTypes>(
        "meta:node:end",
        (event) => {
          if (event.result.status === "error") {
            errorEvent = event;
          }
        },
      );

      graph.register(sinkNode);
      graph.register(errorSinkNode);

      await graph.emit("test:start", "fail");

      expect(mockHandler).toHaveBeenCalledWith("fail", expect.anything());
      expect(errorEvent).toBeDefined();
      expect(errorEvent.result.error).toBe(error);
    });
  });

  describe("ForkNode", () => {
    it("should fork events from array", async () => {
      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        (data: string) => [`${data}-1`, `${data}-2`, `${data}-3`],
      );

      const results: string[] = [];
      const sinkNode = new SinkNode<"test:fork", TestEventTypes>(
        "test:fork",
        (data) => {
          results.push(data);
        },
      );

      graph.register(forkNode);
      graph.register(sinkNode);

      await graph.emit("test:start", "item");

      expect(results).toEqual(["item-1", "item-2", "item-3"]);
    });

    it("should fork events from async generator", async () => {
      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        async function* (data: string) {
          for (let i = 1; i <= 3; i++) {
            yield `${data}-${i}`;
          }
        },
      );

      const results: string[] = [];
      const sinkNode = new SinkNode<"test:fork", TestEventTypes>(
        "test:fork",
        (data) => {
          results.push(data);
        },
      );

      graph.register(forkNode);
      graph.register(sinkNode);

      await graph.emit("test:start", "async");

      expect(results).toEqual(["async-1", "async-2", "async-3"]);
    });

    it("should fork events from promise of array", async () => {
      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        async (data: string) => {
          await new Promise((resolve) => setTimeout(resolve, 10));
          return [`${data}-delayed-1`, `${data}-delayed-2`];
        },
      );

      const results: string[] = [];
      const sinkNode = new SinkNode<"test:fork", TestEventTypes>(
        "test:fork",
        (data) => {
          results.push(data);
        },
      );

      graph.register(forkNode);
      graph.register(sinkNode);

      await graph.emit("test:start", "promise");

      expect(results).toEqual(["promise-delayed-1", "promise-delayed-2"]);
    });

    it("should handle empty fork results", async () => {
      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        () => [],
      );

      const results: string[] = [];
      const sinkNode = new SinkNode<"test:fork", TestEventTypes>(
        "test:fork",
        (data) => {
          results.push(data);
        },
      );

      graph.register(forkNode);
      graph.register(sinkNode);

      await graph.emit("test:start", "empty");

      expect(results).toEqual([]);
    });

    it("should handle fork generator errors", async () => {
      const error = new Error("Fork failed");
      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        () => {
          throw error;
        },
      );

      let errorEvent: any;
      const errorSinkNode = new SinkNode<"meta:node:end", TestEventTypes>(
        "meta:node:end",
        (event) => {
          if (event.result.status === "error") {
            errorEvent = event;
          }
        },
      );

      graph.register(forkNode);
      graph.register(errorSinkNode);

      await graph.emit("test:start", "fail");

      expect(errorEvent).toBeDefined();
      expect(errorEvent.result.error).toBe(error);
    });
  });

  describe("JoinNode", () => {
    it("should collect and reduce forked events", async () => {
      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        (data: string) => [`${data}-1`, `${data}-2`, `${data}-3`],
      );

      const joinNode = new JoinNode<"test:fork", "test:join", TestEventTypes>(
        forkNode,
        "test:fork",
        "test:join",
        (events: readonly string[]) => events.join(", "),
      );

      let result: string | undefined;
      const sinkNode = new SinkNode<"test:join", TestEventTypes>(
        "test:join",
        (data) => {
          result = data;
        },
      );

      graph.register(forkNode);
      graph.register(joinNode);
      graph.register(sinkNode);

      await graph.emit("test:start", "test");

      expect(result).toBe("test-1, test-2, test-3");
    });

    it("should handle async reducer", async () => {
      const forkNode = new ForkNode<TestEventTypes, "test:number", "test:fork">(
        "test:number",
        "test:fork",
        (n: number) => [`${n}`, `${n * 2}`, `${n * 3}`],
      );

      const joinNode = new JoinNode<"test:fork", "test:join", TestEventTypes>(
        forkNode,
        "test:fork",
        "test:join",
        async (events: readonly string[]) => {
          await new Promise((resolve) => setTimeout(resolve, 10));
          return events.map(Number).reduce((sum, n) => sum + n, 0).toString();
        },
      );

      let result: string | undefined;
      const sinkNode = new SinkNode<"test:join", TestEventTypes>(
        "test:join",
        (data) => {
          result = data;
        },
      );

      graph.register(forkNode);
      graph.register(joinNode);
      graph.register(sinkNode);

      await graph.emit("test:number", 5);

      expect(result).toBe("30");
    });

    it("should handle empty fork collection", async () => {
      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        () => [],
      );

      const joinNode = new JoinNode<"test:fork", "test:join", TestEventTypes>(
        forkNode,
        "test:fork",
        "test:join",
        (events: readonly string[]) => `count: ${events.length}`,
      );

      let result: string | undefined;
      const sinkNode = new SinkNode<"test:join", TestEventTypes>(
        "test:join",
        (data) => {
          result = data;
        },
      );

      graph.register(forkNode);
      graph.register(joinNode);
      graph.register(sinkNode);

      await graph.emit("test:start", "empty");

      expect(result).toBe("count: 0");
    });

    it("should handle join reducer errors", async () => {
      const error = new Error("Join failed");
      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        () => ["a", "b"],
      );

      const joinNode = new JoinNode<"test:fork", "test:join", TestEventTypes>(
        forkNode,
        "test:fork",
        "test:join",
        () => {
          throw error;
        },
      );

      let errorEvent: any;
      const errorSinkNode = new SinkNode<"meta:node:end", TestEventTypes>(
        "meta:node:end",
        (event) => {
          if (event.result.status === "error") {
            errorEvent = event;
          }
        },
      );

      graph.register(forkNode);
      graph.register(joinNode);
      graph.register(errorSinkNode);

      await graph.emit("test:start", "fail");

      expect(errorEvent).toBeDefined();
      expect(errorEvent.result.error).toBe(error);
    });
  });

  describe("Integration Tests", () => {
    it("should handle complex pipeline with all node types", async () => {
      let processedData: string | undefined;
      let sideEffectCalled = false;

      const transformNode = new TransformNode<
        "test:start",
        "test:transform",
        TestEventTypes
      >("test:start", "test:transform", (data: string) => `processed-${data}`);

      const forkNode = new ForkNode<
        TestEventTypes,
        "test:transform",
        "test:fork"
      >("test:transform", "test:fork", (data: string) => [
        `${data}-branch1`,
        `${data}-branch2`,
      ]);

      const joinNode = new JoinNode<"test:fork", "test:join", TestEventTypes>(
        forkNode,
        "test:fork",
        "test:join",
        (events: readonly string[]) => events.join(" + "),
      );

      const finalSinkNode = new SinkNode<"test:join", TestEventTypes>(
        "test:join",
        (data) => {
          processedData = data;
        },
      );

      const sideEffectNode = new SinkNode<"test:transform", TestEventTypes>(
        "test:transform",
        () => {
          sideEffectCalled = true;
        },
      );

      graph.register(transformNode);
      graph.register(forkNode);
      graph.register(joinNode);
      graph.register(finalSinkNode);
      graph.register(sideEffectNode);

      await graph.emit("test:start", "input");

      expect(processedData).toBe(
        "processed-input-branch1 + processed-input-branch2",
      );
      expect(sideEffectCalled).toBe(true);
    });

    it("should handle multiple concurrent invocations", async () => {
      const results: string[] = [];

      const transformNode = new TransformNode<
        "test:start",
        "test:sink",
        TestEventTypes
      >("test:start", "test:sink", async (data: string) => {
        await new Promise((resolve) => setTimeout(resolve, Math.random() * 20));
        return `processed-${data}`;
      });

      const sinkNode = new SinkNode<"test:sink", TestEventTypes>(
        "test:sink",
        (data) => {
          results.push(data);
        },
      );

      graph.register(transformNode);
      graph.register(sinkNode);

      await Promise.all([
        graph.emit("test:start", "input1"),
        graph.emit("test:start", "input2"),
        graph.emit("test:start", "input3"),
      ]);

      expect(results).toHaveLength(3);
      expect(results).toEqual(
        expect.arrayContaining([
          "processed-input1",
          "processed-input2",
          "processed-input3",
        ]),
      );
    });
  });

  describe("Meta Events and Observability", () => {
    it("should emit meta:node:begin and meta:node:end events", async () => {
      const metaEvents: any[] = [];

      const transformNode = new TransformNode<
        "test:start",
        "test:transform",
        TestEventTypes
      >("test:start", "test:transform", async (data: string) => {
        await new Promise((resolve) => setTimeout(resolve, 10));
        return data.toUpperCase();
      });

      const metaSinkNode = new SinkNode<"meta:node:begin", TestEventTypes>(
        "meta:node:begin",
        (event) => {
          metaEvents.push({ type: "begin", ...event });
        },
      );

      const metaEndSinkNode = new SinkNode<"meta:node:end", TestEventTypes>(
        "meta:node:end",
        (event) => {
          metaEvents.push({ type: "end", ...event });
        },
      );

      graph.register(transformNode);
      graph.register(metaSinkNode);
      graph.register(metaEndSinkNode);

      await graph.emit("test:start", "timing");

      expect(metaEvents).toHaveLength(2);

      const beginEvent = metaEvents.find((e) => e.type === "begin");
      const endEvent = metaEvents.find((e) => e.type === "end");

      expect(beginEvent).toBeDefined();
      expect(endEvent).toBeDefined();
      expect(beginEvent.invocationId).toBe(endEvent.invocationId);
      expect(endEvent.durationInMs).toBeGreaterThanOrEqual(10);
      expect(endEvent.result.status).toBe("success");
      expect(endEvent.result.result).toBe("TIMING");
    });

    it("should emit meta:fan-out events for fork-join patterns", async () => {
      const fanOutEvents: any[] = [];

      const forkNode = new ForkNode<TestEventTypes, "test:start", "test:fork">(
        "test:start",
        "test:fork",
        () => ["a", "b", "c"],
      );
      const joinNode = new JoinNode<"test:fork", "test:join", TestEventTypes>(
        forkNode,
        "test:fork",
        "test:join",
        (events) => events.join("-"),
      );

      const fanOutBeginSink = new SinkNode<
        "meta:fan-out:begin",
        TestEventTypes
      >("meta:fan-out:begin", (event) => {
        fanOutEvents.push({ type: "begin", ...event });
      });

      const fanOutEndSink = new SinkNode<"meta:fan-out:end", TestEventTypes>(
        "meta:fan-out:end",
        (event) => {
          fanOutEvents.push({ type: "end", ...event });
        },
      );

      graph.register(forkNode);
      graph.register(joinNode);
      graph.register(fanOutBeginSink);
      graph.register(fanOutEndSink);

      await graph.emit("test:start", "fan-out-test");

      expect(fanOutEvents).toHaveLength(2);

      const beginEvent = fanOutEvents.find((e) => e.type === "begin");
      const endEvent = fanOutEvents.find((e) => e.type === "end");

      expect(beginEvent).toBeDefined();
      expect(endEvent).toBeDefined();
      expect(beginEvent.nodeId).toBe(forkNode.Id);
      expect(beginEvent.invocationId).toBe(endEvent.invocationId);
      expect(beginEvent.batchId).toBe(endEvent.batchId);
    });
  });
});
