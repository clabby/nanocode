use std::path::Path;

use nanocode_digest::blake3;
use nanocode_durability_core::{EncodedPayload, JournalState, Transition};
use nanocode_turnlog::{Format, Formats, Layout, Release};

pub const FORMATS: &str = "bin/nanocode-sim/formats.txt";
pub const CORPUS: &str = "bin/nanocode-sim/formats";
const CODEC: &str = "crates/core/turnlog/src/codec.rs";
const REGISTRY: &str = "crates/core/turnlog/src/formats.rs";
const LAYOUTS: &str = "crates/core/turnlog/src/layouts.rs";
const UNRELEASED: &str = "unreleased";
const COMMAND: &str = "nanocode-sim --formats-corpus";
const DEFAULT: &str = "default";
const ROW_FORMAT: &str = "row_format";
const DURABILITY_STATE: &str = "durability_state";
const WRITTEN: &str = "written";
const UNWRITTEN: &str = "unwritten";
const PROBE: &str = "probe";
const RULE: &str = "a writer writes only what the previous release reads (docs/CONCURRENCY.md rule 11): ship the reader first, then name its release here";
pub const DIGEST_NAME_CHARS: usize = 12;

struct Declared {
    name: &'static str,
    source: &'static str,
    declaration: &'static str,
    released: &'static [(&'static str, &'static str)],
}

const DECLARED: [Declared; 3] = [
    Declared {
        name: "session_checkpoint",
        source: "crates/core/agent/src/session/contract.rs",
        declaration: "const CHECKPOINT_FORMAT: &str = ",
        released: &[("nanocode-session-checkpoint/1", "build-de300ce")],
    },
    Declared {
        name: "jsonl_archive",
        source: "crates/integrations/store-jsonl/src/archive.rs",
        declaration: "const FORMAT: u8 = ",
        released: &[("2", "build-d5b21f1")],
    },
    Declared {
        name: "antigravity_state",
        source: "crates/backends/antigravity/src/durability.rs",
        declaration: "pub const FORMAT: &str = ",
        released: &[("antigravity.v1", "build-3274348")],
    },
];

const fn sources(format: Format) -> &'static [&'static str] {
    match format {
        Format::Tagged => &[CODEC],
        Format::Stamped => &[CODEC, REGISTRY],
    }
}

pub fn digest(root: &Path, format: Format) -> std::io::Result<String> {
    digest_of(root, sources(format))
}

fn digest_of(root: &Path, sources: &[&str]) -> std::io::Result<String> {
    let mut bytes = Vec::new();
    for source in sources {
        bytes.extend_from_slice(source.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&std::fs::read(root.join(source))?);
        bytes.push(0);
    }
    Ok(blake3(&bytes).to_hex().as_str().to_owned())
}

const fn release_name(release: Release) -> &'static str {
    match release {
        Release::First(name) => name,
        Release::Unreleased => UNRELEASED,
    }
}

fn invalid(error: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
}

fn durability_default() -> Result<u8, nanocode_durability_core::Error> {
    let mut state = JournalState::default();
    let payload = EncodedPayload::encode(PROBE)?;
    state.apply_transition(
        1,
        Transition::OperationAccepted {
            operation_id: PROBE.to_owned(),
            input: payload.clone(),
        },
    )?;
    state.apply_transition(
        2,
        Transition::OperationCompleted {
            operation_id: PROBE.to_owned(),
            checkpoint: payload.clone(),
            output: payload,
        },
    )?;
    state.seal_receipts()?;
    assert!(
        state.has_operations(),
        "the probe's operation is sealed, not lost"
    );
    Ok(state.format())
}

fn declared(root: &Path, format: &Declared) -> std::io::Result<String> {
    let text = std::fs::read_to_string(root.join(format.source))?;
    let mut values = text.lines().filter_map(|line| {
        let value = line
            .trim()
            .strip_prefix(format.declaration)?
            .strip_suffix(';')?;
        Some(value.trim_matches('"').to_owned())
    });
    let value = values.next().ok_or_else(|| {
        invalid(format!(
            "{} declares no '{}'",
            format.source, format.declaration
        ))
    })?;
    if values.next().is_some() {
        return Err(invalid(format!(
            "{} declares '{}' more than once",
            format.source, format.declaration
        )));
    }
    assert!(!value.is_empty(), "a declared format has a value");
    Ok(value)
}

fn readers(root: &Path, text: &mut String) -> std::io::Result<()> {
    for (format, release) in Formats::all() {
        let line = format!(
            "{} {} {}\n",
            format.version(),
            release_name(release),
            digest(root, format)?
        );
        text.push_str(&line);
    }
    for (layout, release) in Formats::layouts() {
        let line = format!(
            "{} {} {}\n",
            layout.name(),
            release_name(release),
            digest_of(root, &[LAYOUTS])?
        );
        text.push_str(&line);
    }
    for (format, release) in JournalState::state_formats() {
        text.push_str(&format!(
            "{DURABILITY_STATE} {format} {}\n",
            release.unwrap_or(UNRELEASED)
        ));
    }
    for format in &DECLARED {
        for (value, release) in format.released {
            text.push_str(&format!("{} {value} {release}\n", format.name));
        }
    }
    Ok(())
}

fn defaults(root: &Path, text: &mut String) -> std::io::Result<()> {
    text.push_str(&format!(
        "{DEFAULT} {ROW_FORMAT} {}\n",
        Formats::writable().version()
    ));
    for (layout, _) in Formats::layouts() {
        let written = if Formats::writes(layout) {
            WRITTEN
        } else {
            UNWRITTEN
        };
        text.push_str(&format!("{DEFAULT} {} {written}\n", layout.name()));
    }
    let state = durability_default().map_err(invalid)?;
    text.push_str(&format!("{DEFAULT} {DURABILITY_STATE} {state}\n"));
    for format in &DECLARED {
        text.push_str(&format!(
            "{DEFAULT} {} {}\n",
            format.name,
            declared(root, format)?
        ));
    }
    Ok(())
}

pub fn lines(root: &Path) -> std::io::Result<String> {
    let mut text = String::new();
    readers(root, &mut text)?;
    defaults(root, &mut text)?;
    assert!(text.ends_with('\n'), "every format line ends");
    Ok(text)
}

fn reads(lines: &str, family: &str, value: &str) -> bool {
    let reader = |line: &str| -> Option<bool> {
        let mut words = line.split(' ');
        match family {
            ROW_FORMAT => (words.next()? == value).then(|| words.next() != Some(UNRELEASED)),
            _ if value == UNWRITTEN => Some(true),
            _ if value == WRITTEN => {
                (words.next()? == family).then(|| words.next() != Some(UNRELEASED))
            }
            _ => (words.next()? == family && words.next()? == value)
                .then(|| words.next() != Some(UNRELEASED)),
        }
    };
    lines
        .lines()
        .filter(|line| !line.starts_with(DEFAULT))
        .filter_map(reader)
        .any(|released| released)
}

fn unreleased_defaults(lines: &str) -> Vec<String> {
    let layouts: Vec<&str> = Layout::ALL.iter().map(|layout| layout.name()).collect();
    let mut problems = Vec::new();
    for line in lines.lines() {
        let Some(rest) = line
            .strip_prefix(DEFAULT)
            .and_then(|rest| rest.strip_prefix(' '))
        else {
            continue;
        };
        let Some((family, value)) = rest.split_once(' ') else {
            problems.push(format!("{FORMATS}: '{line}' names no default value"));
            continue;
        };
        let layout = layouts.contains(&family);
        assert!(
            !layout || value == WRITTEN || value == UNWRITTEN,
            "a layout is written or not"
        );
        if !reads(lines, family, value) {
            problems.push(format!(
                "{FORMATS}: the default {family} format is {value}, which no release reads; {RULE}"
            ));
        }
    }
    problems
}

pub fn check(root: &Path) -> std::io::Result<Vec<String>> {
    let recorded = std::fs::read_to_string(root.join(FORMATS))?;
    let wanted = lines(root)?;
    let mut problems = Vec::new();
    for (line, want) in recorded.lines().zip(wanted.lines()) {
        if line != want {
            problems.push(format!(
                "{FORMATS}: records '{line}' where the registries and the encoder sources give '{want}'; a format or a default changed, so run {COMMAND} to regenerate the corpus and the digests, then check the previous release still reads them with nanocode-sim --scenario formats"
            ));
        }
    }
    if recorded.lines().count() != wanted.lines().count() {
        problems.push(format!(
            "{FORMATS}: records {} lines where the registries give {}; run {COMMAND}",
            recorded.lines().count(),
            wanted.lines().count()
        ));
    }
    problems.extend(unreleased_defaults(&wanted));
    for (format, _) in Formats::all() {
        let digest = digest(root, format)?;
        let sample = format!(
            "{}-{}-0.rows",
            format.version(),
            &digest[..DIGEST_NAME_CHARS]
        );
        if !root.join(CORPUS).join(&sample).exists() {
            problems.push(format!(
                "{CORPUS}: no {sample} for format {}'s encoder digest; run {COMMAND}",
                format.version()
            ));
        }
    }
    Ok(problems)
}
