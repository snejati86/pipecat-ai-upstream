# transforms

The rewrites of `utils/text/transforms`: `strip_markdown`, `voice_formatter` and every `expand_*`, `normalize_*` and
`email_to_speech` transform, `replace_text`, `pronunciation_transform`, and English, Spanish and Turkish. Each
constructor returns a `Transform`, which is a `pipecat.processors.TextTransform`. A `Transform` holds its own
`Languages`: register a language with `t.languages.register(LanguageFamily { .. })`. Upstream's registry is shared by
the whole process.

`regex.blood` is a backtracking engine with the syntax and results of Python's `re`, for the patterns here and those an
application gives `replace_text`.

## Differences

- Warnings upstream logs are kept in `languages.take_warnings()`.
- A language is a `SpokenLanguage`: its attributes in `Words`, its methods in `Rules`, both checked by `register` with
  upstream's messages. Upstream finds which methods a subclass overrides; here a rule left out is `.None`.
- A rule that calls upstream's default one builds a `SpokenLanguage` without that rule and asks it.
- A TTS service skips a transform for which `writes_pronunciations()` is true while it cannot read markup. Upstream
  checks for a `PronunciationTransform`.
- `num2words` speaks only English and Spanish here, the languages upstream's `num2words`-based languages use it for. A
  registered language gives `Rules.cardinal`, and `Rules.say_ordinal` for ordinals, itself.
- Text on which upstream raises, dropping it, is kept: an abbreviation written with a letter that only matches its
  own when case is ignored ("5 lbſ"), a currency code the language maps to a currency it doesn't name, or text that
  already has the private-use characters `strip_markdown` uses.
- In the regular expressions, a group captured inside a repeat that can match nothing may keep a different capture
  than in Python. Lookbehinds of varying width, conditional groups, `(?L)`, `(?a)`, `(?x)`
  and `\N{...}` are refused as invalid, as is a pattern that comes to over 100,000 steps once its counted repeats are
  written out.

## Not ported

- `transform` functions that are coroutines doing I/O. A `TextTransform` answers at once.
