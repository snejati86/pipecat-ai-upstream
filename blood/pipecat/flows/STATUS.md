# Status of the flows area

Ports `pipecat/flows/`: `types.py`, `exceptions.py`, `config.py`, `flow.py`, `actions.py`, `adapters.py` and
`manager.py`. `flow_config.schema.json` is upstream's file, unchanged.

A `FlowManager` holds no pipeline: it takes frames and calls in, and gives frames, events and tool changes out.
`FlowRunner` connects one to a `PipelineWorker`, and `FlowTools` to an `LLMService`.

## Not ported

- What only makes sense for Python callables: reading a direct function's signature and docstring
  (`FlowFunction.direct` takes the parameters), turning arguments into enum members, handlers with fewer parameters,
  sync handlers, and the checks and warnings about them: not callable, not async, wrong first parameter, annotated as
  returning a node. The deprecated `flows_direct_function` decorator and `task=` argument are left out for the same
  reason, and so are all deprecation warnings.
- The `transport` property. A handler has its own.
- The checks of a node's form that the types make unnecessary, such as missing `task_messages` and a function in an
  invalid format.
- The RTVI protocol version check before a client is told of a node.
- Asking the model for a summary. The manager puts out `SummaryRequested`; the application sends
  `LLMService.inference_request` and gives the text to `finish_summary`.

## Different from upstream

- Handlers are names, which one `FlowHandler` runs. `Pending` stands for a handler that awaits something.
- A handler can't wait for `set_node_from_config`. `queue_node` enters the node once the handler returns, and what
  the handler returned takes effect after that. Several nodes are entered one after the other. A failure to enter it fails the handler, as upstream's exception would.
- A node without a name is called `node-1`, `node-2` and so on. Upstream uses a UUID.
- Upstream's `FunctionActionFrame` and `ActionFinishedFrame` are `PipelineFlushFrame`s whose origin is `pipecat.flows`,
  so observers see that name. An interruption drops them no more than upstream's.
- A flow moves when a call's result is in the context. Upstream learns that from the aggregator. Here
  `FlowHooks.unsettled` asks the context; without that hook a marker that follows the result says so, and it waits
  behind a response that another call's result has set off.
- A `tts_say` without text as the first action of all doesn't hold the node up. Upstream waits forever for an action
  that never started. The recording script lifts that wait.
- The RTVI message is sent as an `OutputTransportMessageUrgentFrame`, when `ManagerConfig.announce_nodes` is set.
- When there is no summary in time, only the manager's own strategy becomes `Append`. A node keeps its strategy, since
  nodes are values.
- An empty summary prompt is refused when a node is entered. Upstream refuses it when the strategy is made.
- Errors in actions and transitions that upstream logs come out as `Failed` and `Warning` events, apart from the frames,
  so their order against the frames isn't kept.
- When a node is entered while the model is still responding, such as to another call's result, the functions of the node
  before are forgotten or replaced at once. Upstream's service goes on knowing them until the new context reaches it.
- When several nodes or actions wait at once, one that comes to ask for a summary does so before the others go on.
  Upstream asks after them.
- Infinities and NaN have no JSON value: metadata with `.inf` or `.nan` is refused, in an action they read as text, and
  JSON text with `Infinity` or `NaN` is not valid. Upstream keeps them. Dates in an action's other fields are text too.
- Invalid JSON is reported without Python's details of where and why.
- Numbers of more than 4300 digits, which PyYAML fails on, are read as text. Documents nested more than 64 deep, and those
  that aliases or merges make larger than 200,000 values, are refused.
- Errors in YAML syntax have this parser's wording. A plain `=` is read as text, where PyYAML fails.

## Checked against upstream

Scripts in `tools/oracle/` write `testdata/flows/`, and the tests compare all of it:

- `flows.py`: what the config models make of documents from upstream's own tests, of its examples with their includes,
  of a YAML corpus and of generated mutations, with each problem's location and message. Also plain YAML scalars and
  placeholders.
- `flows_builds.py`: the nodes or problems that `Flow` finds for those configs, given handlers that lack names or have
  them twice.
- `flows_runs.py`: 141 conversations, 120 of them random, on `FlowManager` with and without a config: each frame,
  handler call, result and error, step by step.

- `flows_verify.py`: more of each, with YAML merges, anchors, tags and huge numbers, values of the wrong type in actions,
  handlers that move the flow twice, and nodes that are set at the same time. Its optional arguments, a scale and a seed,
  make other and larger sets.

`runner_tests.blood` runs flows on real pipelines, with interruptions, timeouts, summaries and an `LLMService`.
