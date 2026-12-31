use std::ffi::OsString;
use std::path::Path;

use chrono::{DateTime, TimeZone, Utc};

use crate::{
    clean_text, writer_from_env, Channel, EventError, EventReader, EventWriter, JsonlReader,
    JsonlWriter, ReadEvents, RejectReason, ScriptEvent, StampedEvent, EVENT_MAX_BYTES, JSONL_1,
};

fn at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 31, 18, 2, 11).unwrap()
}

fn until() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 31, 18, 22, 11).unwrap()
}

/// Every kind, with and without its optional fields.
fn every_kind() -> Vec<StampedEvent> {
    vec![
        StampedEvent::new(
            at(),
            ScriptEvent::Progress {
                doing: "UI tests".into(),
                done: Some(43),
                total: Some(74),
            },
        ),
        StampedEvent::new(
            at(),
            ScriptEvent::Progress {
                doing: "UI tests".into(),
                done: Some(43),
                total: None,
            },
        ),
        StampedEvent::new(
            at(),
            ScriptEvent::Progress {
                doing: "Building".into(),
                done: None,
                total: None,
            },
        ),
        StampedEvent::new(
            at(),
            ScriptEvent::WaitPerson {
                message: "Allow access in the dialog on this Mac".into(),
            },
        ),
        StampedEvent::new(
            at(),
            ScriptEvent::WaitQuiet {
                message: "CI checks".into(),
                until: Some(until()),
            },
        ),
        StampedEvent::new(
            at(),
            ScriptEvent::WaitQuiet {
                message: "CI checks".into(),
                until: None,
            },
        ),
        StampedEvent::new(at(), ScriptEvent::WaitClear),
    ]
}

/// Writes `events` with a `JsonlWriter` to a new file and gives the file's text.
fn written(events: &[StampedEvent]) -> String {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.jsonl");
    let writer = JsonlWriter::new(&path);
    for event in events {
        writer.write(event).unwrap();
    }
    std::fs::read_to_string(&path).unwrap()
}

fn read(text: &str) -> ReadEvents {
    JsonlReader::new().read(text.as_bytes())
}

#[test]
fn every_kind_survives_a_write_and_a_read() {
    let events = every_kind();
    let text = written(&events);
    let read = read(&text);
    assert_eq!(read.events, events);
    assert!(read.rejected.is_empty(), "{:?}", read.rejected);
    assert_eq!(read.consumed, text.len());
}

#[test]
fn a_time_with_fractional_seconds_survives_a_write_and_a_read() {
    let at = Utc.timestamp_opt(1_798_740_131, 123_456_789).unwrap();
    let events = vec![StampedEvent::new(at, ScriptEvent::WaitClear)];
    assert_eq!(read(&written(&events)).events, events);
}

#[test]
fn the_lines_are_as_the_format_shows_them() {
    let text = written(&[
        every_kind()[0].clone(),
        every_kind()[3].clone(),
        every_kind()[4].clone(),
        every_kind()[6].clone(),
    ]);
    assert_eq!(
        text,
        concat!(
            r#"{"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"UI tests","done":43,"total":74}"#,
            "\n",
            r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_person","message":"Allow access in the dialog on this Mac"}"#,
            "\n",
            r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_quiet","message":"CI checks","until":"2026-12-31T18:22:11Z"}"#,
            "\n",
            r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_clear"}"#,
            "\n",
        )
    );
}

#[test]
fn an_unknown_optional_field_is_written_as_null() {
    let text = written(&[every_kind()[2].clone(), every_kind()[5].clone()]);
    assert_eq!(
        text,
        concat!(
            r#"{"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"Building","done":null,"total":null}"#,
            "\n",
            r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_quiet","message":"CI checks","until":null}"#,
            "\n",
        )
    );
}

#[test]
fn a_missing_optional_field_reads_as_none() {
    let read = read(concat!(
        r#"{"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"Building"}"#,
        "\n",
        r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_quiet","message":"CI checks"}"#,
        "\n",
    ));
    assert_eq!(
        read.events,
        vec![every_kind()[2].clone(), every_kind()[5].clone()]
    );
    assert!(read.rejected.is_empty());
}

#[test]
fn malformed_and_oversized_events_are_rejected_and_the_events_after_them_are_read() {
    let good = r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_clear"}"#;
    let big = format!(
        r#"{{"at":"2026-12-31T18:02:11Z","kind":"wait_person","message":"{}"}}"#,
        "x".repeat(EVENT_MAX_BYTES)
    );
    let bad = [
        "not json",
        r#"["an", "array"]"#,
        r#"{"at":"2026-12-31T18:02:11Z"}"#,
        r#"{"at":"2026-12-31T18:02:11Z","kind":7}"#,
        r#"{"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"x","done":"many"}"#,
        r#"{"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"x","done":-1}"#,
        r#"{"at":"yesterday","kind":"wait_clear"}"#,
        r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_person"}"#,
        r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_quiet","message":"x","until":"soon"}"#,
    ];
    let mut text = String::new();
    let mut starts = Vec::new();
    for line in bad.iter().copied().chain([big.as_str()]) {
        text.push_str(good);
        text.push('\n');
        starts.push(text.len());
        text.push_str(line);
        text.push('\n');
    }
    text.push_str(good);
    text.push('\n');

    let read = read(&text);
    assert_eq!(read.events.len(), bad.len() + 2);
    assert!(read
        .events
        .iter()
        .all(|e| e.event == ScriptEvent::WaitClear));
    assert_eq!(read.consumed, text.len());
    assert_eq!(read.rejected.len(), bad.len() + 1);
    for (rejected, start) in read.rejected.iter().zip(&starts) {
        assert_eq!(rejected.at_byte, *start);
    }
    for rejected in &read.rejected[..bad.len()] {
        assert!(
            matches!(rejected.reason, RejectReason::Malformed { .. }),
            "{rejected:?}"
        );
    }
    assert_eq!(
        read.rejected[bad.len()].reason,
        RejectReason::TooLarge {
            bytes: big.len() + 1
        }
    );
}

#[test]
fn an_event_of_exactly_the_limit_is_read() {
    let head = r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_clear","pad":""#;
    let tail = "\"}\n";
    let line = format!(
        "{head}{}{tail}",
        "x".repeat(EVENT_MAX_BYTES - head.len() - tail.len())
    );
    assert_eq!(line.len(), EVENT_MAX_BYTES);
    let read = read(&line);
    assert_eq!(read.events.len(), 1);
    assert!(read.rejected.is_empty());
}

#[test]
fn an_unfinished_last_event_is_left_and_read_once_it_is_finished() {
    let first = "{\"at\":\"2026-12-31T18:02:11Z\",\"kind\":\"wait_clear\"}\n";
    let second = "{\"at\":\"2026-12-31T18:02:11Z\",\"kind\":\"wait_person\",\"message\":\"Unlock the keychain\"}\n";
    let cut = second.len() / 2;

    let mut buffer = format!("{first}{}", &second[..cut]);
    let read_one = read(&buffer);
    assert_eq!(
        read_one.events,
        vec![StampedEvent::new(at(), ScriptEvent::WaitClear)]
    );
    assert!(read_one.rejected.is_empty());
    assert_eq!(read_one.consumed, first.len());

    buffer.drain(..read_one.consumed);
    buffer.push_str(&second[cut..]);
    let read_two = read(&buffer);
    assert_eq!(
        read_two.events,
        vec![StampedEvent::new(
            at(),
            ScriptEvent::WaitPerson {
                message: "Unlock the keychain".into()
            }
        )]
    );
    assert!(read_two.rejected.is_empty());
    assert_eq!(read_two.consumed, buffer.len());
}

#[test]
fn an_unfinished_event_already_over_the_limit_is_rejected() {
    let tail = format!(
        r#"{{"at":"2026-12-31T18:02:11Z","kind":"wait_person","message":"{}"#,
        "x".repeat(EVENT_MAX_BYTES)
    );
    let read = read(&tail);
    assert!(read.events.is_empty());
    assert_eq!(read.consumed, tail.len());
    assert_eq!(
        read.rejected[0].reason,
        RejectReason::TooLarge { bytes: tail.len() }
    );
}

#[test]
fn a_reader_skips_an_unknown_kind_and_an_unknown_field() {
    let read = read(concat!(
        r#"{"at":"2026-12-31T18:02:11Z","kind":"stage","name":"Build"}"#,
        "\n",
        r#"{"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"UI tests","done":43,"total":74,"unit":"tests"}"#,
        "\n",
        r#"{"at":"2026-12-31T18:02:11Z","kind":"wait_clear","why":{"nested":[1,2]}}"#,
        "\n",
    ));
    assert_eq!(
        read.events,
        vec![
            every_kind()[0].clone(),
            StampedEvent::new(at(), ScriptEvent::WaitClear)
        ]
    );
    assert!(read.rejected.is_empty(), "{:?}", read.rejected);
}

#[test]
fn a_blank_line_and_a_crlf_ending_are_accepted() {
    let read = read("\n  \r\n{\"at\":\"2026-12-31T18:02:11Z\",\"kind\":\"wait_clear\"}\r\n");
    assert_eq!(
        read.events,
        vec![StampedEvent::new(at(), ScriptEvent::WaitClear)]
    );
    assert!(read.rejected.is_empty());
}

#[test]
fn a_time_with_an_offset_reads_as_utc() {
    let read = read("{\"at\":\"2026-12-31T19:02:11+01:00\",\"kind\":\"wait_clear\"}\n");
    assert_eq!(
        read.events,
        vec![StampedEvent::new(at(), ScriptEvent::WaitClear)]
    );
}

#[test]
fn text_loses_control_characters_and_is_cut_to_200_characters() {
    assert_eq!(clean_text("a\tb\u{1b}[31mc\nd"), "ab[31mcd");
    let long = "é".repeat(250);
    assert_eq!(clean_text(&long).chars().count(), 200);

    // On write.
    let text = written(&[StampedEvent::new(
        at(),
        ScriptEvent::WaitPerson {
            message: format!("one\ntwo\u{7}{long}"),
        },
    )]);
    let read_back = read(&text);
    let expected = clean_text(&format!("onetwo{long}"));
    assert_eq!(
        read_back.events[0].event,
        ScriptEvent::WaitPerson {
            message: expected.clone()
        }
    );
    assert!(!text.contains("\\n") && !text.contains("\\u0007"));

    // On read, for a script that writes the file itself.
    let line = format!(
        "{{\"at\":\"2026-12-31T18:02:11Z\",\"kind\":\"progress\",\"doing\":\"one\\ntwo\\u0007{long}\"}}\n"
    );
    assert_eq!(
        read(&line).events[0].event,
        ScriptEvent::Progress {
            doing: expected,
            done: None,
            total: None
        }
    );
}

#[test]
fn a_writer_and_a_channel_with_different_formats_give_an_error_that_names_both() {
    let channel = Channel::new("/tmp/events.jsonl", "jsonl-2");
    let err = channel.writer().err().expect("jsonl-2 is unknown");
    assert!(matches!(err, EventError::UnknownFormat { .. }), "{err:?}");
    assert_eq!(
        err.to_string(),
        "this program writes jsonl-1, and the engine asks for jsonl-2"
    );

    let from_vars = Channel::from_vars(
        Some(OsString::from("/tmp/events.jsonl")),
        Some(OsString::from("jsonl-2")),
    )
    .expect("the file is set");
    assert_eq!(
        from_vars.writer().err().map(|e| e.to_string()).as_deref(),
        Some("this program writes jsonl-1, and the engine asks for jsonl-2")
    );
    assert!(crate::reader("jsonl-2").is_err());
}

#[test]
fn the_channel_gives_no_writer_without_a_file_and_refuses_a_relative_one() {
    assert!(Channel::from_vars(None, Some(OsString::from(JSONL_1))).is_none());
    assert!(Channel::from_vars(Some(OsString::new()), None).is_none());

    let relative = Channel::from_vars(Some(OsString::from("events.jsonl")), None).unwrap();
    assert!(matches!(
        relative.writer().err(),
        Some(EventError::NotAbsolute(path)) if path.as_path() == Path::new("events.jsonl")
    ));
}

#[test]
fn a_channel_without_a_format_is_jsonl_1_and_its_vars_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.jsonl");
    let channel = Channel::from_vars(Some(path.clone().into_os_string()), None).unwrap();
    assert_eq!(channel, Channel::new(&path, JSONL_1));

    let vars = channel.vars();
    let again = Channel::from_vars(Some(vars[0].1.clone()), Some(vars[1].1.clone())).unwrap();
    assert_eq!(again, channel);
    assert_eq!(vars[0].0, "RUNKON_EVENTS_FILE");
    assert_eq!(vars[1].0, "RUNKON_EVENTS_FORMAT");

    let event = StampedEvent::new(at(), ScriptEvent::WaitClear);
    channel.writer().unwrap().write(&event).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(
        crate::reader(JSONL_1).unwrap().read(&bytes).events,
        vec![event]
    );
}

#[test]
fn writer_from_env_gives_none_outside_a_script_step() {
    // The tests of this binary never set the variable.
    if std::env::var_os("RUNKON_EVENTS_FILE").is_none() {
        assert!(writer_from_env().unwrap().is_none());
    }
}

#[test]
fn an_io_error_names_the_events_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("removed").join("events.jsonl");
    let writer = Channel::new(&path, "jsonl-1").writer().unwrap();
    let err = writer
        .write(&StampedEvent::now(ScriptEvent::WaitClear))
        .expect_err("the directory isn't there");
    assert!(
        matches!(&err, EventError::Io { path: p, .. } if p == &path),
        "{err:?}"
    );
    assert!(
        err.to_string().contains(&path.display().to_string()),
        "{err}"
    );
}

// ---- The command (#483) ----

mod command {
    use std::ffi::OsString;

    use chrono::{DateTime, TimeDelta, TimeZone, Utc};

    use crate::command::{parse, parse_end, run_with};
    use crate::{EventReader, JsonlReader, ScriptEvent};

    fn args(list: &[&str]) -> Vec<OsString> {
        list.iter().map(OsString::from).collect()
    }

    /// Runs the command with `list` and the channel's two values, and gives the exit code
    /// and stderr.
    fn run(list: &[&str], file: Option<&std::path::Path>, format: Option<&str>) -> (i32, String) {
        let mut stderr = Vec::new();
        let code = run_with(
            args(list),
            file.map(|f| f.as_os_str().to_owned()),
            format.map(OsString::from),
            &mut stderr,
        );
        (code, String::from_utf8(stderr).unwrap())
    }

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 31, 18, 2, 11).unwrap()
    }

    #[test]
    fn each_wrong_use_exits_2_and_says_what_is_right() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("events.jsonl");
        let wrong: &[&[&str]] = &[
            // No command, an unknown command, an unknown wait.
            &[],
            &["foo"],
            &["wait"],
            &["wait", "bogus"],
            // A missing or empty text.
            &["progress"],
            &["progress", ""],
            &["progress", "   "],
            &["progress", "\u{7}\t\n"],
            &["wait", "person"],
            &["wait", "person", ""],
            &["wait", "quiet"],
            &["wait", "quiet", " "],
            // A count that isn't a number.
            &["progress", "UI tests", "many"],
            &["progress", "UI tests", "-1"],
            &["progress", "UI tests", "4.5"],
            &["progress", "UI tests", "43", "lots"],
            // An end it can't read, or none.
            &["wait", "quiet", "CI checks", "--until"],
            &["wait", "quiet", "CI checks", "--until", "soon"],
            &["wait", "quiet", "CI checks", "--until", "20"],
            // Extra or unknown arguments.
            &["progress", "UI tests", "1", "2", "3"],
            &["wait", "person", "Allow", "access"],
            &["wait", "quiet", "CI checks", "--for", "20m"],
            &["wait", "quiet", "CI checks", "--until", "20m", "more"],
            &["wait", "clear", "now"],
        ];
        for list in wrong {
            let (code, stderr) = run(list, Some(&file), None);
            assert_eq!(code, 2, "{list:?}: {stderr}");
            assert!(stderr.starts_with("runkon-event: "), "{list:?}: {stderr}");
            assert!(
                stderr.contains("runkon-event wait quiet <message> [--until <end>]"),
                "{list:?} names the right forms: {stderr}"
            );
            // Outside a script step it is still wrong use.
            assert_eq!(run(list, None, None).0, 2, "{list:?} outside a step");
        }
        assert!(!file.exists(), "a wrong use writes no event");
    }

    #[test]
    fn until_takes_a_duration_from_now() {
        let cases = [
            ("20m", TimeDelta::minutes(20)),
            ("1h", TimeDelta::hours(1)),
            ("90s", TimeDelta::seconds(90)),
            ("2d", TimeDelta::days(2)),
            ("1h30m", TimeDelta::minutes(90)),
            ("0s", TimeDelta::zero()),
        ];
        for (end, after) in cases {
            assert_eq!(parse_end(end, now()), Ok(now() + after), "{end}");
        }
    }

    #[test]
    fn until_takes_an_rfc_3339_time() {
        let utc = Utc.with_ymd_and_hms(2026, 12, 31, 17, 22, 11).unwrap();
        assert_eq!(parse_end("2026-12-31T18:22:11+01:00", now()), Ok(utc));
        assert_eq!(parse_end("2026-12-31T17:22:11Z", now()), Ok(utc));
    }

    #[test]
    fn until_refuses_anything_else() {
        for end in [
            "",
            "20",
            "m",
            "-5m",
            "1.5h",
            "20 minutes",
            "20M",
            "1w",
            "2026-12-31",
            "18:22:11",
            "tomorrow",
            "99999999999999999999s",
            "9223372036854775807d",
        ] {
            assert!(parse_end(end, now()).is_err(), "{end:?} is refused");
            let (code, stderr) = run(&["wait", "quiet", "CI checks", "--until", end], None, None);
            assert_eq!(code, 2, "{end:?}: {stderr}");
            assert!(stderr.contains("RFC 3339"), "{end:?}: {stderr}");
        }
    }

    #[test]
    fn the_arguments_give_each_kind() {
        let cases: Vec<(&[&str], ScriptEvent)> = vec![
            (
                &["progress", "UI tests", "43", "74"],
                ScriptEvent::Progress {
                    doing: "UI tests".into(),
                    done: Some(43),
                    total: Some(74),
                },
            ),
            (
                &["progress", "UI tests", "43"],
                ScriptEvent::Progress {
                    doing: "UI tests".into(),
                    done: Some(43),
                    total: None,
                },
            ),
            (
                &["progress", "Building"],
                ScriptEvent::Progress {
                    doing: "Building".into(),
                    done: None,
                    total: None,
                },
            ),
            (
                &["wait", "person", "Allow access"],
                ScriptEvent::WaitPerson {
                    message: "Allow access".into(),
                },
            ),
            (
                &["wait", "quiet", "CI checks"],
                ScriptEvent::WaitQuiet {
                    message: "CI checks".into(),
                    until: None,
                },
            ),
            (
                &["wait", "quiet", "CI checks", "--until", "20m"],
                ScriptEvent::WaitQuiet {
                    message: "CI checks".into(),
                    until: Some(now() + TimeDelta::minutes(20)),
                },
            ),
            (&["wait", "clear"], ScriptEvent::WaitClear),
        ];
        for (list, event) in cases {
            assert_eq!(parse(&args(list), now()), Ok(event), "{list:?}");
        }
    }

    #[test]
    fn a_sent_event_reaches_the_file_with_until_near_now() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("events.jsonl");
        let before = Utc::now();
        let (code, stderr) = run(
            &["wait", "quiet", "CI checks", "--until", "20m"],
            Some(&file),
            Some("jsonl-1"),
        );
        let after = Utc::now();
        assert_eq!((code, stderr.as_str()), (0, ""));
        let read = JsonlReader::new().read(&std::fs::read(&file).unwrap());
        assert!(read.rejected.is_empty(), "{:?}", read.rejected);
        let [event] = read.events.as_slice() else {
            panic!("one event: {:?}", read.events);
        };
        let ScriptEvent::WaitQuiet {
            until: Some(until), ..
        } = &event.event
        else {
            panic!("{event:?}");
        };
        let until = *until;
        // jsonl-1 keeps the time to the second or finer, so allow a second each way.
        let twenty = TimeDelta::minutes(20);
        assert!(until >= before + twenty - TimeDelta::seconds(1), "{until}");
        assert!(until <= after + twenty + TimeDelta::seconds(1), "{until}");
    }

    #[test]
    fn without_an_events_file_it_does_nothing_and_exits_0() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            run(&["progress", "UI tests", "43", "74"], None, None),
            (0, String::new())
        );
        assert_eq!(
            run(&["wait", "clear"], None, Some("jsonl-1")),
            (0, String::new())
        );
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            0,
            "no file is made"
        );
    }

    #[test]
    fn a_file_it_cant_write_exits_0_and_says_the_event_was_lost() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("removed").join("events.jsonl");
        for file in [missing.as_path(), dir.path()] {
            let (code, stderr) = run(&["wait", "clear"], Some(file), Some("jsonl-1"));
            assert_eq!(code, 0, "{file:?}: {stderr}");
            assert!(
                stderr.starts_with("runkon-event: the event was lost: "),
                "{file:?}: {stderr}"
            );
            assert!(stderr.contains(&file.display().to_string()), "{stderr}");
        }
        // A relative file is lost too.
        let (code, stderr) = run(
            &["wait", "clear"],
            Some(std::path::Path::new("events.jsonl")),
            None,
        );
        assert_eq!(code, 0);
        assert!(stderr.contains("the event was lost"), "{stderr}");
    }

    #[test]
    fn an_unknown_format_exits_0_and_names_both_formats() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("events.jsonl");
        let (code, stderr) = run(&["wait", "clear"], Some(&file), Some("jsonl-2"));
        assert_eq!(code, 0, "{stderr}");
        assert!(stderr.contains("the event was lost"), "{stderr}");
        assert!(stderr.contains("jsonl-1"), "{stderr}");
        assert!(stderr.contains("jsonl-2"), "{stderr}");
        assert!(!file.exists());
    }
}
