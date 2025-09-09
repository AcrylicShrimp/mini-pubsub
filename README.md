# Event-Based Node Graph

A powerful TypeScript library for building event-driven data processing pipelines with a pub/sub architecture. Create composable, observable, and type-safe processing graphs using nodes that communicate through events.

## Features

- 🔄 **Event-Driven Architecture**: Built on pub/sub pattern with `mitt` for reliable event handling
- 🎯 **Type-Safe**: Full TypeScript support with generic event types and compile-time validation
- 📊 **Observable**: Built-in meta events for monitoring execution, timing, and debugging
- 🔧 **Composable**: Mix and match different node types to build complex processing pipelines
- ⚡ **Async Support**: Native support for async operations, generators, and promises
- 🔀 **Fan-Out/Fan-In**: Powerful fork-join patterns for parallel processing and aggregation

## Quick Start

```typescript
import { Graph, SinkNode, TransformNode } from "./graph";

// Define your event types
type MyEvents = {
  input: string;
  processed: string;
  "meta:node:begin": MetaNodeBeginEvent;
  "meta:node:end": MetaNodeEndEvent;
};

// Create a graph
const graph = new Graph<MyEvents>();

// Add nodes
const processor = new TransformNode("input", "processed", (data: string) =>
  data.toUpperCase(),
);

const logger = new SinkNode("processed", (data: string) =>
  console.log("Result:", data),
);

// Register nodes
graph.register(processor);
graph.register(logger);

// Emit events
await graph.emit("input", "hello world");
// Output: Result: HELLO WORLD
```

## Core Concepts

### Graph

The `Graph` class is the central coordinator that manages event flow between nodes. It uses an internal event emitter to route events and tracks execution state.

```typescript
const graph = new Graph<EventTypes>();
graph.register(node);
await graph.emit("event-type", payload);
```

### Events

All communication happens through typed events. Each event has:

- **Type**: String key identifying the event
- **Payload**: The data being passed
- **Metadata**: Automatic tracking with `invocationId` and optional `batchId`

### Nodes

Abstract processing units that transform, route, or consume events:

## Node Types

### TransformNode

Transforms events from one type to another. Perfect for data processing, validation, and conversion.

```typescript
// Synchronous transformation
const upperCase = new TransformNode("input", "output", (text: string) =>
  text.toUpperCase(),
);

// Asynchronous transformation
const fetchData = new TransformNode("url", "data", async (url: string) => {
  const response = await fetch(url);
  return await response.json();
});

// Complex transformation with error handling
const validator = new TransformNode("raw", "validated", (data: unknown) => {
  if (typeof data !== "object") {
    throw new Error("Invalid data format");
  }
  return data as ValidatedData;
});
```

### SinkNode

Terminal nodes that perform side effects without producing output. Ideal for logging, persistence, notifications.

```typescript
// Simple logging
const logger = new SinkNode("data", (data: any) =>
  console.log("Processed:", data),
);

// Database persistence
const saver = new SinkNode("user-data", async (user: User) => {
  await database.users.create(user);
});

// Notification sender
const notifier = new SinkNode("alert", async (message: string) => {
  await sendSlackNotification(message);
});
```

### ForkNode

Splits single events into multiple parallel streams. Supports various data sources and async operations.

```typescript
// Array-based forking
const arrayFork = new ForkNode(
  "batch",
  "item",
  (batch: string[]) => batch, // Each item becomes separate event
);

// Async generator forking
const generatorFork = new ForkNode("range", "number", async function* (
  count: number,
) {
  for (let i = 0; i < count; i++) {
    yield i;
  }
});

// Promise-based forking
const promiseFork = new ForkNode("query", "result", async (query: string) => {
  const results = await searchDatabase(query);
  return results; // Each result becomes separate event
});

// Dynamic forking with processing
const processingFork = new ForkNode(
  "file",
  "chunk",
  async (filePath: string) => {
    const content = await fs.readFile(filePath, "utf8");
    return content.split("\n"); // Each line becomes separate event
  },
);
```

### JoinNode

Collects events from a specific ForkNode and reduces them into a single result. Provides powerful aggregation capabilities.

```typescript
const fork = new ForkNode("numbers", "number", (numbers: number[]) => numbers);

// Sum all numbers
const sum = new JoinNode(fork, "number", "sum", (numbers: readonly number[]) =>
  numbers.reduce((a, b) => a + b, 0),
);

// Async aggregation
const asyncJoin = new JoinNode(
  fork,
  "user-id",
  "user-data",
  async (userIds: readonly string[]) => {
    const users = await Promise.all(userIds.map((id) => fetchUser(id)));
    return users.filter((user) => user.isActive);
  },
);

// Complex aggregation
const analytics = new JoinNode(
  fork,
  "event",
  "report",
  (events: readonly AnalyticsEvent[]) => ({
    total: events.length,
    byType: groupBy(events, "type"),
    timeRange: {
      start: Math.min(...events.map((e) => e.timestamp)),
      end: Math.max(...events.map((e) => e.timestamp)),
    },
  }),
);
```

## Advanced Examples

### Data Processing Pipeline

```typescript
type DataPipeline = {
  "raw-data": string;
  "parsed-data": ParsedData;
  "validated-data": ValidatedData;
  "processed-item": ProcessedItem;
  "final-result": FinalResult;
  error: Error;
  // ... meta events
};

const pipeline = new Graph<DataPipeline>();

// Parse incoming data
const parser = new TransformNode("raw-data", "parsed-data", (raw: string) =>
  JSON.parse(raw),
);

// Validate structure
const validator = new TransformNode(
  "parsed-data",
  "validated-data",
  (data: ParsedData) => {
    if (!isValid(data)) throw new Error("Validation failed");
    return data as ValidatedData;
  },
);

// Process each item in parallel
const itemFork = new ForkNode(
  "validated-data",
  "processed-item",
  (data: ValidatedData) => data.items.map(processItem),
);

// Combine results
const combiner = new JoinNode(
  itemFork,
  "processed-item",
  "final-result",
  (items: readonly ProcessedItem[]) => ({
    count: items.length,
    items: items,
    processedAt: new Date(),
  }),
);

// Handle errors
const errorHandler = new SinkNode("error", (error: Error) =>
  logger.error("Pipeline error:", error),
);

// Register all nodes
[parser, validator, itemFork, combiner, errorHandler].forEach((node) =>
  pipeline.register(node),
);

// Process data
await pipeline.emit("raw-data", jsonString);
```

### Real-time Analytics

```typescript
type AnalyticsPipeline = {
  "user-action": UserAction;
  "filtered-action": UserAction;
  metric: Metric;
  "aggregated-metrics": MetricSummary;
  alert: Alert;
  // ... meta events
};

const analytics = new Graph<AnalyticsPipeline>();

// Filter relevant actions
const filter = new TransformNode(
  "user-action",
  "filtered-action",
  (action: UserAction) => {
    if (action.type === "purchase" || action.value > 100) {
      return action;
    }
    throw new Error("Action filtered out");
  },
);

// Extract metrics
const metricExtractor = new ForkNode(
  "filtered-action",
  "metric",
  (action: UserAction) => [
    { type: "revenue", value: action.value, userId: action.userId },
    { type: "activity", value: 1, userId: action.userId },
    { type: "category", value: 1, category: action.category },
  ],
);

// Aggregate metrics
const aggregator = new JoinNode(
  metricExtractor,
  "metric",
  "aggregated-metrics",
  (metrics: readonly Metric[]) => ({
    totalRevenue: metrics
      .filter((m) => m.type === "revenue")
      .reduce((sum, m) => sum + m.value, 0),
    totalActivity: metrics.filter((m) => m.type === "activity").length,
    topCategories: getTopCategories(
      metrics.filter((m) => m.type === "category"),
    ),
  }),
);

// Generate alerts
const alertGenerator = new TransformNode(
  "aggregated-metrics",
  "alert",
  (summary: MetricSummary) => {
    if (summary.totalRevenue > 10000) {
      return {
        type: "high-revenue",
        message: `High revenue: $${summary.totalRevenue}`,
      };
    }
    throw new Error("No alert needed");
  },
);

// Send alerts
const alertSender = new SinkNode(
  "alert",
  async (alert: Alert) => await sendAlert(alert),
);
```

### File Processing System

```typescript
type FileProcessor = {
  "file-path": string;
  "file-content": string;
  line: string;
  "processed-line": ProcessedLine;
  "file-summary": FileSummary;
  "batch-complete": BatchResult;
  // ... meta events
};

const fileSystem = new Graph<FileProcessor>();

// Read file
const reader = new TransformNode(
  "file-path",
  "file-content",
  async (path: string) => await fs.readFile(path, "utf8"),
);

// Split into lines
const lineSplitter = new ForkNode("file-content", "line", (content: string) =>
  content.split("\n").filter((line) => line.trim()),
);

// Process each line
const lineProcessor = new TransformNode(
  "line",
  "processed-line",
  (line: string) => ({
    original: line,
    words: line.split(" ").length,
    characters: line.length,
    processed: line.trim().toLowerCase(),
  }),
);

// Summarize file
const summarizer = new JoinNode(
  lineSplitter,
  "processed-line",
  "file-summary",
  (lines: readonly ProcessedLine[]) => ({
    totalLines: lines.length,
    totalWords: lines.reduce((sum, line) => sum + line.words, 0),
    totalCharacters: lines.reduce((sum, line) => sum + line.characters, 0),
    averageWordsPerLine:
      lines.reduce((sum, line) => sum + line.words, 0) / lines.length,
  }),
);

// Store results
const storage = new SinkNode(
  "file-summary",
  async (summary: FileSummary) => await database.summaries.create(summary),
);
```

## Observability & Debugging

The graph automatically emits meta events for monitoring and debugging:

```typescript
// Track execution timing
const timer = new SinkNode("meta:node:begin", (event: MetaNodeBeginEvent) => {
  console.log(`Node ${event.nodeId} started processing ${event.eventType}`);
});

const performance = new SinkNode("meta:node:end", (event: MetaNodeEndEvent) => {
  console.log(`Node ${event.nodeId} completed in ${event.durationInMs}ms`);
  if (event.result.status === "error") {
    console.error("Node error:", event.result.error);
  }
});

// Track fan-out operations
const fanOutTracker = new SinkNode(
  "meta:fan-out:begin",
  (event: MetaFanOutBeginEvent) => {
    console.log(`Fan-out operation started for node ${event.nodeId}`);
  },
);

// Register monitoring nodes
[timer, performance, fanOutTracker].forEach((node) => graph.register(node));
```

## Error Handling

Errors are automatically caught and reported through meta events:

```typescript
// Nodes that might fail
const riskyTransform = new TransformNode("input", "output", (data: any) => {
  if (Math.random() < 0.1) {
    throw new Error("Random failure");
  }
  return processData(data);
});

// Error monitoring
const errorMonitor = new SinkNode(
  "meta:node:end",
  (event: MetaNodeEndEvent) => {
    if (event.result.status === "error") {
      // Log error
      logger.error(`Error in ${event.eventType}:`, event.result.error);

      // Send to error tracking service
      errorTracker.capture(event.result.error, {
        nodeId: event.nodeId,
        eventType: event.eventType,
        duration: event.durationInMs,
      });
    }
  },
);

// Retry logic (custom implementation)
const retryHandler = new TransformNode(
  "input",
  "output",
  async (data: any, graph, attempt = 0) => {
    try {
      return await riskyOperation(data);
    } catch (error) {
      if (attempt < 3) {
        await new Promise((resolve) => setTimeout(resolve, 1000 * attempt));
        return retryHandler.handler(data, graph, attempt + 1);
      }
      throw error;
    }
  },
);
```

## Best Practices

### 1. Type Safety

Always define comprehensive event types:

```typescript
type MyEvents = {
  // Data events
  "user-input": UserInput;
  "validated-user": ValidatedUser;
  "processed-user": ProcessedUser;

  // Meta events (required)
  "meta:node:begin": MetaNodeBeginEvent;
  "meta:node:end": MetaNodeEndEvent;
  "meta:fan-out:begin": MetaFanOutBeginEvent;
  "meta:fan-out:end": MetaFanOutEndEvent;

  // Error events
  "validation-error": ValidationError;
};
```

### 2. Node Naming

Use descriptive names for better debugging:

```typescript
const userValidator = new TransformNode(
  "user-input",
  "validated-user",
  validateUser,
  "user-validator", // Optional name for debugging
);
```

### 3. Error Boundaries

Create dedicated error handling nodes:

```typescript
const globalErrorHandler = new SinkNode(
  "meta:node:end",
  (event: MetaNodeEndEvent) => {
    if (event.result.status === "error") {
      handleError(event.result.error, event);
    }
  },
);
```

### 4. Modular Design

Break complex processing into smaller, testable nodes:

```typescript
// Instead of one complex node
const complexProcessor = new TransformNode("input", "output", (data) =>
  validate(transform(normalize(data))),
);

// Use a pipeline of simple nodes
const normalizer = new TransformNode("input", "normalized", normalize);
const transformer = new TransformNode("normalized", "transformed", transform);
const validator = new TransformNode("transformed", "output", validate);
```

### 5. Testing

Test nodes individually and integration flows:

```typescript
describe("UserProcessor", () => {
  it("should validate user input", async () => {
    const graph = new Graph<MyEvents>();
    const validator = new TransformNode("input", "validated", validateUser);

    let result: ValidatedUser | undefined;
    const sink = new SinkNode("validated", (user) => {
      result = user;
    });

    graph.register(validator);
    graph.register(sink);

    await graph.emit("input", mockUserInput);

    expect(result).toBeDefined();
    expect(result.email).toMatch(/\S+@\S+\.\S+/);
  });
});
```

## API Reference

### Graph<E>

```typescript
class Graph<E extends MinimumEventTypes> {
  constructor(...nodes: Node<E>[]);
  register(node: Node<E>): void;
  emit<K extends keyof E>(eventType: K, payload: E[K]): Promise<void>;
}
```

### TransformNode<I, O, E>

```typescript
class TransformNode<
  I extends keyof E & string,
  O extends keyof E & string,
  E extends MinimumEventTypes,
> {
  constructor(
    inputEventType: I,
    outputEventType: O,
    handler: (
      event: E[I],
      graph: Emitter<GraphEvent<E>>,
    ) => E[O] | Promise<E[O]>,
    name?: string,
  );
}
```

### SinkNode<I, E>

```typescript
class SinkNode<I extends keyof E & string, E extends MinimumEventTypes> {
  constructor(
    inputEventType: I,
    handler: (
      event: E[I],
      graph: Emitter<GraphEvent<E>>,
    ) => void | Promise<void>,
    name?: string,
  );
}
```

### ForkNode<E, I, O>

```typescript
class ForkNode<
  E extends MinimumEventTypes,
  I extends keyof E & string,
  O extends keyof E & string,
> {
  constructor(
    inputEventType: I,
    outputEventType: O,
    generator: (
      event: E[I],
      graph: Emitter<GraphEvent<E>>,
    ) =>
      | Iterable<E[O]>
      | AsyncIterable<E[O]>
      | Promise<Iterable<E[O]>>
      | Promise<AsyncIterable<E[O]>>,
    name?: string,
  );
}
```

### JoinNode<I, O, E>

```typescript
class JoinNode<
  I extends keyof E & string,
  O extends keyof E & string,
  E extends MinimumEventTypes,
> {
  constructor(
    fanOutNode: FanOutNode<E>,
    inputEventType: I,
    outputEventType: O,
    reducer: (
      events: readonly E[I][],
      graph: Emitter<GraphEvent<E>>,
    ) => E[O] | Promise<E[O]>,
    name?: string,
  );
}
```

## License

MIT License - see LICENSE file for details.
