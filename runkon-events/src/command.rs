//! The `runkon-event` command, as a function that a host's own binary calls.
//!
//! Scripts in any language call the command, so none of them writes a format itself:
//!
//! ```sh
//! event() { "${RUNKON_EVENT:-true}" "$@"; }
//!
//! event progress "UI tests" 43 74
//! event wait person "Allow access in the dialog on this Mac"
//! event wait quiet "CI checks" --until 20m
//! event wait clear
//! ```

use std::ffi::OsString;
use std::io::Write;

use chrono::{DateTime, TimeDelta, Utc};

use crate::channel::{Channel, EVENTS_FILE_VAR, EVENTS_FORMAT_VAR};
use crate::model::{clean_text, ScriptEvent, StampedEvent};

/// The name the command gives itself on stderr, whatever the host's binary is called.
const NAME: &str = "runkon-event";

/// The right forms, written to stderr after a wrong use.
const USAGE: &str = "\
usage:
  runkon-event progress <doing> [<done> [<total>]]
  runkon-event wait person <message>
  runkon-event wait quiet <message> [--until <end>]
  runkon-event wait clear
<done> and <total> are whole numbers. <end> is a duration from now, such as 20m, 1h or
1h30m (units s, m, h and d), or an RFC 3339 time, such as 2026-12-31T18:22:11Z.
";

/// The exit code of a sent event, of a call outside a script step, and of a lost event.
const EXIT_OK: i32 = 0;

/// The exit code of a wrong use.
const EXIT_USAGE: i32 = 2;

/// Runs the `runkon-event` command with `args`, the arguments after the program's name,
/// and gives its exit code. It never writes to stdout.
///
/// | Exit code | When |
/// |---|---|
/// | 0 | The event was sent; or the command doesn't run in a script step (`RUNKON_EVENTS_FILE` isn't set), and it does nothing; or the event was lost (a file that can't be written, or a format it doesn't know), and it says so on stderr |
/// | 2 | Wrong use: an unknown command, a missing or empty text, a count that isn't a number, an end it can't read. It says on stderr what is right |
///
/// A lost event exits 0, so a script with `set -e` never stops because of it. The
/// arguments are checked before the channel, so a wrong use exits 2 outside a script step
/// too.
///
/// ```no_run
/// # fn called_as(_: &str) -> bool { true }
/// // The host's binary, called through a link named `runkon-event`:
/// if called_as("runkon-event") {
///     std::process::exit(runkon_events::command::run(std::env::args_os().skip(1)));
/// }
/// ```
pub fn run<I, A>(args: I) -> i32
where
    I: IntoIterator<Item = A>,
    A: Into<OsString>,
{
    run_with(
        args.into_iter().map(Into::into).collect(),
        std::env::var_os(EVENTS_FILE_VAR),
        std::env::var_os(EVENTS_FORMAT_VAR),
        &mut std::io::stderr(),
    )
}

/// [`run`], with the values of the channel's variables and stderr given.
pub(crate) fn run_with(
    args: Vec<OsString>,
    file: Option<OsString>,
    format: Option<OsString>,
    stderr: &mut dyn Write,
) -> i32 {
    let event = match parse(&args, Utc::now()) {
        Ok(event) => event,
        Err(wrong) => {
            // Nothing more can be done when stderr itself fails.
            let _ = write!(stderr, "{NAME}: {wrong}\n{USAGE}");
            return EXIT_USAGE;
        }
    };
    let Some(channel) = Channel::from_vars(file, format) else {
        return EXIT_OK;
    };
    if let Err(e) = channel
        .writer()
        .and_then(|w| w.write(&StampedEvent::now(event)))
    {
        let _ = writeln!(stderr, "{NAME}: the event was lost: {e}");
    }
    EXIT_OK
}

/// The event `args` ask for, or what is wrong with them. `now` is where a duration starts.
pub(crate) fn parse(args: &[OsString], now: DateTime<Utc>) -> Result<ScriptEvent, String> {
    let Some((command, rest)) = args.split_first() else {
        return Err("no command given".into());
    };
    match command.to_str() {
        Some("progress") => parse_progress(rest),
        Some("wait") => {
            let Some((kind, rest)) = rest.split_first() else {
                return Err("`wait` needs `person`, `quiet` or `clear`".into());
            };
            match kind.to_str() {
                Some("person") => {
                    let message = text(rest.first(), "wait person", "<message>")?;
                    no_more(&rest[1..], "wait person")?;
                    Ok(ScriptEvent::WaitPerson { message })
                }
                Some("quiet") => parse_quiet(rest, now),
                Some("clear") => {
                    no_more(rest, "wait clear")?;
                    Ok(ScriptEvent::WaitClear)
                }
                _ => Err(format!(
                    "unknown wait `{}`: it is `person`, `quiet` or `clear`",
                    kind.to_string_lossy()
                )),
            }
        }
        _ => Err(format!(
            "unknown command `{}`: it is `progress` or `wait`",
            command.to_string_lossy()
        )),
    }
}

fn parse_progress(rest: &[OsString]) -> Result<ScriptEvent, String> {
    let doing = text(rest.first(), "progress", "<doing>")?;
    let done = rest.get(1).map(|n| count(n, "<done>")).transpose()?;
    let total = rest.get(2).map(|n| count(n, "<total>")).transpose()?;
    no_more(rest.get(3..).unwrap_or_default(), "progress")?;
    Ok(ScriptEvent::Progress { doing, done, total })
}

fn parse_quiet(rest: &[OsString], now: DateTime<Utc>) -> Result<ScriptEvent, String> {
    let message = text(rest.first(), "wait quiet", "<message>")?;
    let until = match rest.get(1..).unwrap_or_default() {
        [] => None,
        [flag, tail @ ..] if flag == "--until" => {
            let Some((end, tail)) = tail.split_first() else {
                return Err("`--until` needs an <end>".into());
            };
            no_more(tail, "wait quiet")?;
            Some(parse_end(&end.to_string_lossy(), now)?)
        }
        [other, ..] => {
            return Err(format!(
                "`wait quiet` takes only `--until <end>` after its <message>, not `{}`",
                other.to_string_lossy()
            ))
        }
    };
    Ok(ScriptEvent::WaitQuiet { message, until })
}

/// The text of `arg`, which must have more than control characters and spaces.
fn text(arg: Option<&OsString>, command: &str, name: &str) -> Result<String, String> {
    let Some(arg) = arg else {
        return Err(format!("`{command}` needs a {name}"));
    };
    let text = arg.to_string_lossy().into_owned();
    if clean_text(&text).trim().is_empty() {
        return Err(format!("the {name} of `{command}` is empty"));
    }
    Ok(text)
}

fn count(arg: &OsString, name: &str) -> Result<u64, String> {
    arg.to_str()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| {
            format!(
                "{name} must be a whole number, not `{}`",
                arg.to_string_lossy()
            )
        })
}

fn no_more(rest: &[OsString], command: &str) -> Result<(), String> {
    match rest.first() {
        None => Ok(()),
        Some(extra) => Err(format!(
            "`{command}` got an extra argument `{}`; quote a text with spaces",
            extra.to_string_lossy()
        )),
    }
}

/// The time `end` names: an RFC 3339 time, or a duration from `now` made of whole-number
/// groups with a unit each, `s`, `m`, `h` or `d`, such as `20m` or `1h30m`.
pub(crate) fn parse_end(end: &str, now: DateTime<Utc>) -> Result<DateTime<Utc>, String> {
    if let Ok(time) = DateTime::parse_from_rfc3339(end) {
        return Ok(time.with_timezone(&Utc));
    }
    let wrong = || {
        format!(
            "can't read the <end> `{end}`: it is a duration such as 20m or 1h, \
             or an RFC 3339 time"
        )
    };
    if end.is_empty() {
        return Err(wrong());
    }
    let mut seconds: i64 = 0;
    let mut digits = String::new();
    for c in end.chars() {
        if c.is_ascii_digit() {
            digits.push(c);
            continue;
        }
        let unit: i64 = match c {
            's' => 1,
            'm' => 60,
            'h' => 60 * 60,
            'd' => 24 * 60 * 60,
            _ => return Err(wrong()),
        };
        if digits.is_empty() {
            return Err(wrong());
        }
        let n: i64 = digits.parse().map_err(|_| wrong())?;
        digits.clear();
        seconds = n
            .checked_mul(unit)
            .and_then(|s| seconds.checked_add(s))
            .ok_or_else(wrong)?;
    }
    if !digits.is_empty() {
        return Err(wrong());
    }
    TimeDelta::try_seconds(seconds)
        .and_then(|d| now.checked_add_signed(d))
        .ok_or_else(wrong)
}
