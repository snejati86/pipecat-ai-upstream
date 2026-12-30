# expressive

Expression tags and readings (`expression`, `adapter`, `perception`, `policy`, `instructions`, `formatter`, `spoken`),
the readers `PerceptionReader`, `tone_reader` and `voice_reader`, and `ToneTagger`.

## Behind traits

Upstream runs these models on the machine. Here the application gives them:

- `PerceptionClassifier` answers a reader's questions: a remote classifier, Pipecat Tone's reader for `tone_reader`, or
  Pipecat Voice's emotion and speaking-style models for `voice_reader`.
- `TaggerNetwork` is the tagger's ONNX network and its Hugging Face tokenizer, for `LocalToneTagger`. Everything around
  it is here: the text the model reads, the truncation it asks for, how the answers become labels, and `config.json`.
- `SentenceTagger` is any other model for `ToneTagger`.

## Differences

- Offsets into text are in bytes. Upstream's are in characters.
- Warnings upstream logs are kept in `take_warnings()`.
- `EXPRESSION_TAG_PATTERN` is `pipecat.textctx.LlmMarkup.expression()`.
- `tone_reader` and `voice_reader` return a `PerceptionReader`. Upstream's are subclasses of it.
- A reader's sources share one classifier type. For classifiers of several kinds, implement `PerceptionClassifier` for
  an enum of them. One classifier can't be in two sources, as each source owns its own.
- Reads still running when the pipeline ends are cancelled as the `EndFrame` goes on. Upstream cancels them soon after,
  when the processor is cleaned up. Both release the transcriptions held first.
- `ToneTagger` labels each sentence at once, in the pipeline's turn. Upstream runs the model in a thread, and the
  sentence waits. The model also loads at once, during setup.
- Text the user types reaches the tagger by `ToneTagger.note_typed_text`. Upstream listens for `RTVISendTextFrame`,
  which the kernel has no frame for.
- A `breaths_per_reply`, layout or class list of the wrong type in `config.json` keeps the tagger from loading. Upstream
  fails later, or runs with it.
- An answer a classifier leaves out is left out of the reading. Upstream's read fails with a `KeyError`, and nothing is
  read.
- Breath kinds whose shares add up to nothing leave a breath plain. Upstream fails, and speaks the sentence untagged.
- Lengths, times and places no sentence or clock can hold, from a classifier, a VAD or a network, are brought into range.
  Upstream raises on some of them.

## Not ported

- Downloading models from Hugging Face, choosing their size and release, and loading one once for every processor that
  uses it (`load_shared_model`, `PipecatToneTaggerModel.download`): the application gives a loaded or loadable model.
- Teaching the LLM the tags is `expression_instructions` here; the LLM service that adds it to its context belongs to
  the llm area.
- Each TTS service's `ExpressionAdapter` belongs to that service.
