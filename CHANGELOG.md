# Changelog

## 0.6.1

- Built with Go 1.27.5, which is now the lowest Go version the module accepts. The API and the events sent are unchanged.

## 0.6.0

- Breaking: `ObserveStreamOptions` takes `UsageAccumulator` instead of `ExtractUsage`, and `MaxBufferedChunks` is removed. Stream usage is now folded chunk by chunk, so streams longer than 256 chunks keep the usage, id, and model of their first chunks (Anthropic input and cache tokens).
- Added `StreamUsageAccumulator`, `NewOpenAIStreamUsageAccumulator`, `NewAnthropicStreamUsageAccumulator`, `NewGeminiStreamUsageAccumulator`, `NewVertexStreamUsageAccumulator`, `NewBedrockStreamUsageAccumulator`, `GetProviderStreamUsageAccumulator`, and the `NewStreamUsageAccumulator` registry field.
- A usage accumulator panic is reported through `OnError` and no longer interrupts the stream.

## 0.5.0

- Added Anthropic advisor usage, per advisor model, as `AdvisorUsage`.
- Added cached audio tokens for Gemini and Vertex AI.
- Added code-execution container sessions.
- Cache writes now use the cache lifetime the response reports.

## 0.4.0

- Web searches are reported as `search_request` in `ExtraUsageUnits`: `ExtractAnthropicUsage` reads Anthropic's `server_tool_use.web_search_requests` (replacing the raw `server_tool_use` entry), and `ExtractOpenAIUsage` reads `tool_usage.web_search.num_requests`.

## 0.3.0

- Added usage extraction for OpenAI Responses API responses and streams.
- Improved cache-write usage reporting by cache TTL for Anthropic, Bedrock, and OpenAI-compatible APIs.
- Added `ExtractAzureUsage` for Microsoft Foundry, and OpenAI-compatible helpers now report the `Provider` you pass.

## 0.2.3

- Added support for tracking normalized `BusinessOutcomeSuccess` boolean flags alongside descriptive statuses.

## 0.2.2

- Initial public beta release of the Cloptima Go LLM observability SDK.
- Added `InitFromEnv(...)` for environment-based setup and disabled pass-through behavior when the SDK is not configured.
- Added `ObserveCall(...)` and `ObserveStream(...)` for instrumenting application-level LLM calls.
- Added `CreateObservedCall(...)`, `CreateObservedStream(...)`, `BindObservedCall(...)`, and `BindObservedStream(...)` for reusable wrapper-boundary integrations.
- Added `InstrumentRoundTripper(...)`, `InstrumentHTTPClient(...)`, and OpenAI-compatible helpers for shared `net/http` instrumentation.
- Added context-first attribution helpers for workflows, tasks, request metadata, and agent-style execution context.
- Added close and signal-shutdown helpers so short-lived Go services can flush buffered telemetry before exit.
- Added payload preview and validation helpers for local testing and CI checks.
- Added OTLP-compatible delivery to Cloptima and OTLP preview helpers.
- Added provider extractors, mapped extractors, multimodal usage support, and public examples for common onboarding paths.
