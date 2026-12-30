# Status: context

Ported from upstream `7d96b51`: `llm_context.py`, `llm_context_realtime_patch.py`, `async_tool_messages.py`,
`llm_context_summarization.py`, `llm_context_summarizer.py`, `adapters/llm/schemas`, `base_llm_adapter.py`,
`open_ai_adapter.py`, `utils/image.py`, and the caches of `utils/file_resolver.py`.
`tools/oracle/context.py` records upstream's results in `testdata/context/cases.json`.

## Different by design

- `LLMSpecificMessage` is the JSON object `{"llm": .., "message": ..}`, since the kernel's messages are JSON values.
- A realtime patch names messages by value and occurrence, because values have no object identity. `from_diff`
  treats the new list as copies, as upstream's transforms produce; the list a patch yields is the same either way,
  though which of several equal messages it keeps can differ when upstream is given the same objects. Removing one of several equal messages by
  other means between diffing and applying can shift which one a patch means.
- The kernel's `LLMContext` has no place for custom tools or applied patches: `OpenAIOptions.custom_tools` and
  `PatchLog` hold them.
- The summarizer returns a `SummarizerEvent` where upstream calls an event handler, takes request ids from `Ctx`
  instead of UUIDs, and names a dedicated LLM instead of holding it. It recognises its last summary message by
  value, not identity.
- Log lines are returned (`AdapterState.warnings`, `SummarizerEvent.Failed`, the count from `messages_for`).
- An empty list of audio frames gives `.None`; upstream raises `IndexError`.

## Not ported

| Upstream | Reason |
|---|---|
| `DirectFunctionWrapper` signature and docstring reading, enum argument conversion | Blood cannot inspect a function at run time. `ParamType` and `tool_from_params` give the same schemas |
| `FunctionSchema.handler`, `tool_options` | Hold callables; registering handlers is the LLM service's area |
| `FileResolver` downloads, storage backends and host classification | Network and disk I/O: `pending_files` names what a service must fetch |
| `LLMContextSummarizationConfig` | Deprecated alias of `LLMAutoContextSummarizationConfig` |
| `pipecat.adapters.*` import shims, sync `get_llm_invocation_params` warning | Python packaging only |
| Provider-native tool lists passed instead of a `ToolsSchema` | The kernel's context holds only `ToolSchema`s; use `CustomTools` |
| Raw images in Pillow modes other than `L`, `RGB`, `RGBA`, `RGBX` and `CMYK` | Refused with `ImageError`; each needs its own Pillow colour conversion |
| Byte-identical JPEGs | Same quality and subsampling as Pillow, from a different encoder |
