# Text: port status

Ports `utils/string.py` and `utils/text/*.py`. Offsets are UTF-8 bytes, where upstream counts code points.

## Checked against upstream

`tools/oracle/text_*.py` run upstream Python over upstream's own fixtures and random mixtures, and record the
results in `testdata/text/`. Sentence splitting covers every language sentencex has rules for; aggregators get
each text whole, by character and in random chunks. More cases can be checked by passing a larger count and
another seed to a script, then running its test. The upstream tests of these modules are ported too.
`text_hostile.py` adds random characters instead of plausible text: every kind of separator, overlapping
delimiters, and texts over sentencex's 10 KB limit.

## Not ported

- `utils/text/transforms/`: outside this assignment, which was the modules directly in `utils/text/`.
- Upstream tests that drive a TTS or LLM service or a turn strategy (most of `test_tts_speakers`, part of
  `test_sentence_tokenizer_language` and `test_compile_phrase_pattern`): they belong with those areas.
- Three tests in `test_sentencex_tokenizer` replace the tokenizer to count its calls. Here the long-word one checks
  only the text that comes out, and the other two are left out.
- `replace_match`: nothing upstream calls it.
- Deprecation warnings, and the deprecated name `AggregationType` for `TextType`.

## Different on purpose

- `aggregate` returns a list, and `flush` a value: nothing here waits, so neither is asynchronous.
- `on_pattern_match(type, handler)` is `watch(type)`, then `take_events()` after each call. An event's `after` says
  how many pieces the call released before it.
- `TextType` is a string constant (`TEXT_TYPE_SENTENCE` and so on), since pattern types are free text.
- `compile_phrase_pattern` is `PhrasePattern`, which finds a match, not a regular expression.
- `BaseTextFilter.update_settings` is the filter's own `settings` field.
- Lowercasing and normalisation use the standard library's Unicode 18 tables; upstream's Python has Unicode 15. The
  results differ only for characters added since. Character classes are generated from Unicode 15.
- The Markdown filter includes the part of Python-Markdown 3.11 it uses: the core and the `tables` extension.
  Attributes are left out, as the filter removes all tags. So one case differs: when a link's address takes in raw
  HTML left open at the end of the text (`[a]\n<??>[a]:<!`), upstream speaks the link's `<a href=..>` tag. Lists and quotes nest at most 200 deep, where Python
  stops at its recursion limit.

`tools/gen_text_data.py` generates `sentence_data.blood` and `unicode_data.blood`.
