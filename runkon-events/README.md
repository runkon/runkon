# runkon-events

Typed events a running script step reports to runkon: how far it is, and that it waits for a person or expects to be quiet.

[![crates.io](https://img.shields.io/crates/v/runkon-events.svg)](https://crates.io/crates/runkon-events)
[![docs.rs](https://docs.rs/runkon-events/badge.svg)](https://docs.rs/runkon-events)
[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

## What it is

- **The model.** `ScriptEvent` is `Progress { doing, done, total }`, `WaitPerson { message }`, `WaitQuiet { message, until }` or `WaitClear`, and `StampedEvent` adds the time the script reported it. `doing` and `message` lose control characters and are cut to 200 characters. The model has no serde and knows nothing of a format.
- **The format.** A format is a pair of an `EventWriter` and an `EventReader`, so it can be replaced without a change to the model. The first one is `jsonl-1`.
- **The channel.** The engine tells a script step where to write through two environment variables, and `writer_from_env()` opens a writer from them.

The crate depends on no other runkon crate, so a script's helper program can write events without pulling in the engine.

## Install

```toml
[dependencies]
runkon-events = "0.29.0-alpha"
```

## Usage

```rust,no_run
use runkon_events::{EventWriter, ScriptEvent, StampedEvent};

fn main() -> Result<(), runkon_events::EventError> {
    // In a Rust program that a script step runs:
    if let Some(writer) = runkon_events::writer_from_env()? {
        writer.write(&StampedEvent::now(ScriptEvent::WaitPerson {
            message: "Unlock the keychain".into(),
        }))?;
    }
    Ok(())
}
```

`writer_from_env` gives `None` when `RUNKON_EVENTS_FILE` isn't set, since the program then doesn't run in a script step. The writer opens the file for each event and appends it with a single write, so several processes of one script can write at the same time, on macOS and Linux.

## The channel

| Variable | Value |
|---|---|
| `RUNKON_EVENTS_FILE` | the absolute path of the attempt's events file |
| `RUNKON_EVENTS_FORMAT` | the format's name, `jsonl-1` |

A missing `RUNKON_EVENTS_FORMAT` means `jsonl-1`. A format the program doesn't write is an error that names both: `this program writes jsonl-1, and the engine asks for jsonl-2`. A relative `RUNKON_EVENTS_FILE` is an error.

## The format `jsonl-1`

One JSON object per line:

```json
{"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"UI tests","done":43,"total":74}
{"at":"2026-12-31T18:02:11Z","kind":"wait_person","message":"Allow access in the dialog on this Mac"}
{"at":"2026-12-31T18:02:11Z","kind":"wait_quiet","message":"CI checks","until":"2026-12-31T18:22:11Z"}
{"at":"2026-12-31T18:02:11Z","kind":"wait_clear"}
```

- `done`, `total` and `until` are `null` when the script doesn't know them.
- A kind the reader doesn't know is skipped, and so are fields it doesn't know, so kinds can be added later.
- An event is at most 4 KiB as written, its line ending included.
- A reader reports a malformed or oversized event as rejected, with the reason, and reads the events after it. An unfinished last event is left for the next read.

## License

Dual-licensed under either:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
