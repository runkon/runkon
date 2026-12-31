//! The `runkon-event` command, end to end through a real shell, with the ticket's `event()`
//! function. The test binary plays the host's binary: a `runkon-event` wrapper script saves
//! its arguments to a file and runs this binary's `command_child` test, which reads them back
//! and calls [`runkon_events::command::run`].
#![cfg(unix)]

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use chrono::{TimeDelta, Utc};
use runkon_events::{
    clean_text, EventReader, JsonlReader, ScriptEvent, StampedEvent, EVENTS_FILE_VAR,
    EVENTS_FORMAT_VAR, EVENT_COMMAND_VAR, JSONL_1,
};

/// The file that holds a child's arguments, NUL-separated. Unset in a normal test run.
const ARGS_VAR: &str = "RUNKON_EVENT_TEST_ARGS";

/// The function a script author writes, from the ticket.
const EVENT_FN: &str = r#"event() { "${RUNKON_EVENT:-true}" "$@"; }"#;

/// What the wrapper runs. Outside a child it returns at once.
#[test]
// The wrapper and this decoder are mirrored by `event_command_child` in
// runkon-flow/src/executors/script.rs (this crate takes no runkon dev-dependency): keep them alike.
fn command_child() {
    let Some(args_file) = std::env::var_os(ARGS_VAR) else {
        return;
    };
    let bytes = std::fs::read(&args_file).expect("the wrapper saved the arguments");
    let _ = std::fs::remove_file(&args_file);
    // Each argument ends in a NUL, so the last piece of the split is the empty rest.
    let mut args: Vec<OsString> = bytes
        .split(|b| *b == 0)
        .map(|a| OsString::from_vec(a.to_vec()))
        .collect();
    args.pop();
    std::process::exit(runkon_events::command::run(args));
}

/// A directory with the `runkon-event` wrapper in it.
struct Host {
    dir: tempfile::TempDir,
    command: PathBuf,
}

impl Host {
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let exe = std::env::current_exe().unwrap();
        let quoted = |p: &Path| {
            let s = p.to_str().expect("a UTF-8 path");
            assert!(!s.contains('\''), "a path without a single quote: {s}");
            format!("'{s}'")
        };
        // libtest prints its own lines on stdout, so the wrapper sends the child's stdout
        // to /dev/null. Its stderr and exit code pass through.
        let wrapper = format!(
            "#!/bin/sh\n\
             args=$(mktemp {dir}/args.XXXXXX) || exit 99\n\
             if [ $# -gt 0 ]; then printf '%s\\0' \"$@\" > \"$args\"; else : > \"$args\"; fi\n\
             exec env {ARGS_VAR}=\"$args\" {exe} --exact command_child --nocapture --test-threads=1 >/dev/null\n",
            dir = quoted(dir.path()),
            exe = quoted(&exe),
        );
        let command = dir.path().join("runkon-event");
        std::fs::write(&command, wrapper).unwrap();
        std::fs::set_permissions(&command, std::fs::Permissions::from_mode(0o755)).unwrap();
        Self { dir, command }
    }

    fn events_file(&self) -> PathBuf {
        self.dir.path().join("events.jsonl")
    }

    /// Runs `script` in `sh`, after the `event()` function, with `args` as `$1`…, and the
    /// variables of `vars` set. Every other event variable is removed.
    fn sh(&self, script: &str, args: &[&str], vars: &[(&str, &OsStr)]) -> Output {
        let mut cmd = Command::new("sh");
        cmd.arg("-c")
            .arg(format!("{EVENT_FN}\n{script}"))
            .arg("sh")
            .args(args)
            .env_remove(EVENT_COMMAND_VAR)
            .env_remove(EVENTS_FILE_VAR)
            .env_remove(EVENTS_FORMAT_VAR)
            .env_remove(ARGS_VAR);
        for (k, v) in vars {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    }

    /// [`Host::sh`] in a script step: the command and the channel are set.
    fn in_step(&self, script: &str, args: &[&str]) -> Output {
        let file = self.events_file();
        self.sh(
            script,
            args,
            &[
                (EVENT_COMMAND_VAR, self.command.as_os_str()),
                (EVENTS_FILE_VAR, file.as_os_str()),
                (EVENTS_FORMAT_VAR, OsStr::new(JSONL_1)),
            ],
        )
    }

    /// The events in the file, which must all be read.
    fn events(&self) -> Vec<StampedEvent> {
        let bytes = std::fs::read(self.events_file()).unwrap();
        let read = JsonlReader::new().read(&bytes);
        assert!(read.rejected.is_empty(), "{:?}", read.rejected);
        assert_eq!(read.consumed, bytes.len(), "the last event is finished");
        read.events
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[track_caller]
fn assert_ok(out: &Output) {
    assert!(
        out.status.success(),
        "{}\nstdout: {}\nstderr: {}",
        out.status,
        text(&out.stdout),
        text(&out.stderr)
    );
}

#[test]
fn a_shell_script_sends_every_kind_of_event_in_order() {
    let host = Host::new();
    let before = Utc::now();
    let out = host.in_step(
        r#"set -e
event progress "UI tests" 43 74
event wait person "Allow access in the dialog on this Mac"
event wait quiet "CI checks" --until 20m
event wait clear
"#,
        &[],
    );
    let after = Utc::now();
    assert_ok(&out);
    assert_eq!(text(&out.stdout), "", "nothing on stdout");
    assert_eq!(text(&out.stderr), "", "nothing on stderr");

    let events: Vec<ScriptEvent> = host.events().into_iter().map(|e| e.event).collect();
    let [progress, person, quiet, clear] = events.as_slice() else {
        panic!("four events: {events:?}");
    };
    assert_eq!(
        progress,
        &ScriptEvent::Progress {
            doing: "UI tests".into(),
            done: Some(43),
            total: Some(74),
        }
    );
    assert_eq!(
        person,
        &ScriptEvent::WaitPerson {
            message: "Allow access in the dialog on this Mac".into(),
        }
    );
    let ScriptEvent::WaitQuiet {
        message,
        until: Some(until),
    } = quiet
    else {
        panic!("a quiet wait with an end: {quiet:?}");
    };
    assert_eq!(message, "CI checks");
    let twenty = TimeDelta::minutes(20);
    assert!(
        *until >= before + twenty - TimeDelta::seconds(1)
            && *until <= after + twenty + TimeDelta::seconds(1),
        "until {until} is 20 minutes after the call"
    );
    assert_eq!(clear, &ScriptEvent::WaitClear);
}

#[test]
fn texts_with_special_characters_arrive_as_runkon_events_stores_them() {
    let host = Host::new();
    let long = "x".repeat(250);
    let texts = [
        r#"he said "hi""#,
        "it's",
        r"back\slash \n not a new line",
        "$HOME and $(echo no) and `echo no`",
        "line one\nline two",
        "a\tb\r",
        r#"{"kind":"wait_clear"}"#,
        "\u{7}bell; a && b | c &",
        "--until",
        "ünïcødé 日本 🎉",
        long.as_str(),
    ];
    let out = host.in_step(
        r#"set -e
for t in "$@"; do
    event wait person "$t"
    event progress "$t" 1 2
done
event wait quiet 'single '"'"'quoted'"'"' and "double"' --until 1h
"#,
        &texts,
    );
    assert_ok(&out);

    let mut expected = Vec::new();
    for t in texts {
        expected.push(ScriptEvent::WaitPerson {
            message: clean_text(t),
        });
        expected.push(ScriptEvent::Progress {
            doing: clean_text(t),
            done: Some(1),
            total: Some(2),
        });
    }
    let mut events: Vec<ScriptEvent> = host.events().into_iter().map(|e| e.event).collect();
    let last = events.pop();
    assert_eq!(events, expected);
    assert!(
        matches!(
            &last,
            Some(ScriptEvent::WaitQuiet { message, until: Some(_) })
                if message == r#"single 'quoted' and "double""#
        ),
        "{last:?}"
    );
    // Each text is one event: the new line in a text didn't split it.
    let lines = std::fs::read(host.events_file()).unwrap();
    assert_eq!(
        lines.iter().filter(|b| **b == b'\n').count(),
        2 * texts.len() + 1
    );
}

#[test]
fn the_function_does_nothing_and_succeeds_without_runkon_event() {
    let host = Host::new();
    // The channel is set, but not the command: the function runs `true`.
    let file = host.events_file();
    let out = host.sh(
        r#"set -e
event progress "UI tests" 43 74
event wait person "Allow access in the dialog on this Mac"
event wait quiet "CI checks" --until 20m
event wait clear
event anything at all
echo done
"#,
        &[],
        &[(EVENTS_FILE_VAR, file.as_os_str())],
    );
    assert_ok(&out);
    assert_eq!(text(&out.stdout), "done\n");
    assert_eq!(text(&out.stderr), "");
    assert!(!file.exists(), "no event is written");
}

#[test]
fn the_command_does_nothing_and_exits_0_without_runkon_events_file() {
    let host = Host::new();
    for args in [
        &["progress", "UI tests", "43", "74"][..],
        &["wait", "person", "Allow access"],
        &["wait", "quiet", "CI checks", "--until", "20m"],
        &["wait", "clear"],
    ] {
        let out = Command::new(&host.command)
            .args(args)
            .env_remove(EVENTS_FILE_VAR)
            .env_remove(EVENTS_FORMAT_VAR)
            .env_remove(ARGS_VAR)
            .output()
            .unwrap();
        assert_ok(&out);
        assert_eq!(text(&out.stderr), "", "{args:?}");
    }
    // Through the function too, in a script with `set -e`.
    let out = host.sh(
        "set -e\nevent wait clear\necho done\n",
        &[],
        &[(EVENT_COMMAND_VAR, host.command.as_os_str())],
    );
    assert_ok(&out);
    assert_eq!(text(&out.stdout), "done\n");
    assert_eq!(text(&out.stderr), "");
    let left: Vec<_> = std::fs::read_dir(host.dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(
        left,
        vec![OsString::from("runkon-event")],
        "no file is made"
    );
}

#[test]
fn a_lost_event_doesnt_stop_a_script_with_set_e() {
    let host = Host::new();
    let missing = host.dir.path().join("removed").join("events.jsonl");
    let unknown = host.events_file();
    let no_names: Vec<&str> = Vec::new();
    let cases = vec![
        (missing.as_path(), JSONL_1, no_names),
        (unknown.as_path(), "jsonl-2", vec!["jsonl-1", "jsonl-2"]),
    ];
    for (file, format, named) in cases {
        let out = host.sh(
            "set -e\nevent wait person 'Unlock the keychain'\necho after\n",
            &[],
            &[
                (EVENT_COMMAND_VAR, host.command.as_os_str()),
                (EVENTS_FILE_VAR, file.as_os_str()),
                (EVENTS_FORMAT_VAR, OsStr::new(format)),
            ],
        );
        assert_ok(&out);
        assert_eq!(text(&out.stdout), "after\n", "the script went on");
        let stderr = text(&out.stderr);
        assert!(
            stderr.contains("runkon-event: the event was lost"),
            "{stderr}"
        );
        for name in named {
            assert!(stderr.contains(name), "{name} in {stderr}");
        }
        assert!(!file.exists(), "{}", file.display());
    }
}

#[test]
fn a_wrong_use_exits_2_through_the_shell() {
    let host = Host::new();
    for args in [
        &["bogus"][..],
        &["wait", "person", ""],
        &["progress", "UI tests", "many"],
        &["wait", "quiet", "CI checks", "--until", "soon"],
    ] {
        let out = host.in_step(r#"event "$@""#, args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(
            text(&out.stderr).contains("usage:"),
            "{args:?}: {}",
            text(&out.stderr)
        );
    }
    assert!(!host.events_file().exists());
    // An argument that isn't UTF-8 is read lossily, not refused.
    let raw = OsStr::from_bytes(b"caf\xe9");
    let out = Command::new(&host.command)
        .arg("wait")
        .arg("person")
        .arg(raw)
        .env(EVENTS_FILE_VAR, host.events_file())
        .output()
        .unwrap();
    assert_ok(&out);
    assert_eq!(
        host.events()
            .into_iter()
            .map(|e| e.event)
            .collect::<Vec<_>>(),
        vec![ScriptEvent::WaitPerson {
            message: "caf\u{fffd}".into()
        }]
    );
}
