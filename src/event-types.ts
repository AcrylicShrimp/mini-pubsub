export type BaseEventTypes = {
  "meta:node:begin": MetaNodeBeginEvent;
  "meta:node:end": MetaNodeEndEvent;
  "meta:fan-out:begin": MetaFanOutBeginEvent;
  "meta:fan-out:end": MetaFanOutEndEvent;
};

export interface MetaNodeBeginEvent {
  invocationId: string;
  nodeId: string;
  eventType: string;
  parameters: unknown;
  startedAt: Date;
}

export interface MetaNodeEndEvent {
  invocationId: string;
  nodeId: string;
  eventType: string;
  parameters: unknown;
  startedAt: Date;
  endedAt: Date;
  durationInMs: number;
  result: MetaNodeEndResultSuccess | MetaNodeEndResultError;
}

export interface MetaFanOutBeginEvent {
  nodeId: string;
}

export interface MetaFanOutEndEvent {}

export type MinimumEventTypes = Record<string, unknown> & BaseEventTypes;

export function isMetaEvent(eventType: string): boolean {
  if (typeof eventType !== "string") return false;
  return eventType.startsWith("meta:");
}

export type AllEventTypes = BaseEventTypes & {
};

export interface MetaNodeEndResultBase<T extends string> {
  status: T;
}

export interface MetaNodeEndResultSuccess<T = unknown>
  extends MetaNodeEndResultBase<"success"> {
  result: T;
}

export interface MetaNodeEndResultError extends MetaNodeEndResultBase<"error"> {
  error: unknown;
}
