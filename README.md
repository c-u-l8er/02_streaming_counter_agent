# 02 — Streaming Counter Agent (Example)

This example demonstrates two runtime-protocol features:

- **Streaming:** the tool sends `agent.tool.stream` updates while it runs
- **Cancellation:** the stub can send `core.tool.cancel` while the tool is mid-flight

## Local protocol test (with the bundled core stub)

In one terminal:

```/dev/null#L1-1
mix run core_stub.exs
```

In another terminal:

```/dev/null#L1-1
mix opensentience.agent
```

The stub will call `count_to` and then send a cancel request.

## Tool

- `com.example.streaming_counter/count_to`
  - input: `{ "n": integer, "delay_ms": integer }`
  - streams progress via `agent.tool.stream` (`channel = "status"`)
  - returns `{ "counted": integer, "canceled": boolean }`
