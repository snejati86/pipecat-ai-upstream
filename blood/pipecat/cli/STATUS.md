# pipecat.cli

The `pipecat` program for bots in Blood. Ports `pipecat/cli/`.

```bash
blood build pipecat.cli.main -o pipecat
export PIPECAT_BLOOD_URL=<git repository with this package in blood/>
./pipecat init my-bot -t websocket -m cascade --stt deepgram_stt --llm openai_llm --tts cartesia_tts
```

- `pipecat init` asks its questions in a terminal, or takes them as options or a JSON file. It writes `server/bot.blood`,
  `server/package.blood`, `.env.example`, a README and `AGENTS.md`. `--dry-run` and `--list-options` print JSON.
- Other commands are programs: `pipecat foo` runs `pipecat-foo` from the `PATH`. So `eval`, `cloud` and `context-hub` work
  where upstream's are installed.
- For other programs: `build_config` (the validator), `project_files`, `services`, `code_for`, `freshness_warning`.

| File | What |
|---|---|
| `services_generated` | Upstream's registry, written by `tools/oracle/cli.py` |
| `code` | The expression that makes each service that exists in Blood |
| `config`, `args`, `wizard` | Validator, command line, questions |
| `project`, `init`, `main`, `hub` | Files, `pipecat init`, the program, the state of the Context Hub's index |

## Tests

- `oracle_tests` replays `testdata/cli/`, recorded from upstream by `tools/oracle/cli.py`: 117 plans with every message of
  the validator, command lines, 40 runs of the wizard, the settings of 40 projects and 49 states of the index.
- `project_tests` writes projects, and has `blood pkg lock` and `blood check` accept them. One has every service that `code`
  can make. It is slow and tagged so. No generated bot has talked to a provider.

## Not ported

| What | Why |
|---|---|
| Services, transports and avatars outside the `blood` part of `--list-options` | They are not in this package. `init` refuses them by name, after upstream's checks |
| Web clients, `Dockerfile`, `pcc-deploy.toml`, Krisp, observability | Upstream's are for Python bots or need parts that don't exist. The first and Krisp are refused, the others left out with a note |
| `pipecat eval` and starter scenarios | The harness needs the eval transport and judges |
| Upstream's guide for coding agents | It is about Python. `AGENTS_GUIDE` is another text for Blood |
| Menus moved through with arrow keys, colours | The questions take a number or a name on a line |

## Different from upstream

- A project needs to know where Pipecat is: `--pipecat-url` and `--pipecat-rev`, or `PIPECAT_BLOOD_URL` and
  `PIPECAT_BLOOD_REV`. There is no default repository. Projects are pinned to a commit, found with `git ls-remote`.
- `--context-hub` is off unless given, because the hub's index is about Pipecat for Python.
- The wizard asks only about what a Blood project can have. `wizard_step(.., only_blood: false)` asks all.
- The quickstart uses WebSocket instead of SmallWebRTC and Daily.
- A wrong option name comes without a guess at the right one.
- The hub's warning about a version older than the project's needs a version of `pipecat-ai`, which Blood projects don't have.
- Files that are in the folder already are kept. Upstream overwrites a README.
