//! The EXI test suite.
//!
//! `exi-suite decode [corpora [uses]]` is the decode tier: every retained capture is
//! replayed through EXI's venue decoders and each decoded event is judged by
//! rules whose expectations come from something EXI did not produce. There is
//! no expected-output file, so a finding has nothing to bless: either the
//! decoder changed what it reports, or the capture and a rule disagree, and
//! both need a reviewed decision. What could not be judged is printed as not
//! judged, never as a pass. Given a deployment's use inventory, its matrix
//! also prints which of that deployment's consumers use each cell.

mod agreement;
mod binary;
mod binary_evidence;
mod controls;
mod coverage;
#[cfg(all(test, feature = "corpora"))]
mod gate_rest;
mod loopback;
mod okx_recovery;
mod registry;
mod reseed;
mod rest;
mod rules;
mod sdk;
mod selfcheck;

// The capture readers live in `exi-capture`; re-exported at the crate root,
// the suite's modules name them through `crate::`.
pub use exi_capture::{capture_format, decimal, evidence, facts, replay, rest_format, rest_replay};

use evidence::Corpus;
use replay::Replay;
use rules::{Judgement, Rule};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

/// Findings printed per rule and capture before the rest are counted.
const PRINTED_PER_RULE: usize = 10;

/// The shares a capture read or decode pool runs on.
const CAPTURE_SHARES: usize = 4;

fn judgement_lines(judgement: &Judgement, label: &str, output: &mut String) {
    let mut by_rule: BTreeMap<Rule, Vec<&str>> = BTreeMap::new();
    for finding in &judgement.findings {
        by_rule.entry(finding.rule).or_default().push(&finding.text);
    }
    for (rule, texts) in by_rule {
        for text in texts.iter().take(PRINTED_PER_RULE) {
            writeln!(output, "      [{}] {text}", rule.label()).expect("writing to a String");
        }
        if texts.len() > PRINTED_PER_RULE {
            writeln!(
                output,
                "      [{}] … {} more in the {label} pass",
                rule.label(),
                texts.len() - PRINTED_PER_RULE
            )
            .expect("writing to a String");
        }
    }
}

/// What one capture printed, and the counts the later passes accumulate.
struct CaptureDecode {
    output: String,
    judged: BTreeMap<Rule, usize>,
    unjudged_total: usize,
    findings: bool,
    replay: Replay,
    recorded: Judgement,
}

/// Decode one capture and judge both passes over it.
fn decode_capture(corpus: &Corpus) -> Result<CaptureDecode, String> {
    let replay = replay::replay(corpus).map_err(|error| error.to_string())?;
    let recorded = rules::judge(corpus, &replay, &replay.recorded);
    let fresh = rules::judge(corpus, &replay, &replay.fresh);
    let findings = recorded.findings.len() + fresh.findings.len();
    let mut output = String::new();
    writeln!(
        output,
        "{:<20} frames {:>6}  events {:>6}  findings {:>5}",
        corpus.name(),
        corpus.frames.len(),
        recorded.events,
        findings
    )
    .expect("writing to a String");
    writeln!(output, "{:<20}   demand: {}", "", replay.demand_label).expect("writing to a String");
    judgement_lines(&recorded, "recorded", &mut output);
    judgement_lines(&fresh, "fresh", &mut output);
    let mut unjudged: BTreeMap<&str, usize> = BTreeMap::new();
    for judgement in [&recorded, &fresh] {
        for (reason, count) in &judgement.unjudged {
            *unjudged.entry(reason).or_default() += count;
        }
    }
    let mut unjudged_total = 0_usize;
    for (reason, count) in unjudged {
        writeln!(output, "      not judged ×{count}: {reason}").expect("writing to a String");
        unjudged_total += count;
    }
    let mut judged: BTreeMap<Rule, usize> = BTreeMap::new();
    for judgement in [&recorded, &fresh] {
        for (rule, count) in &judgement.judged {
            *judged.entry(*rule).or_default() += count;
        }
    }
    Ok(CaptureDecode {
        output,
        judged,
        unjudged_total,
        findings: findings > 0,
        replay,
        recorded,
    })
}

/// Read every capture on the shares. A read installs no process-global state,
/// so captures may be read in any order.
fn read_captures(directories: &[PathBuf]) -> Vec<Result<Corpus, String>> {
    let next = AtomicUsize::new(0);
    let mut read: Vec<Option<Result<Corpus, String>>> =
        (0..directories.len()).map(|_| None).collect();
    thread::scope(|scope| {
        let shares: Vec<_> = (0..CAPTURE_SHARES.min(directories.len()))
            .map(|_| {
                scope.spawn(|| {
                    let mut share = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(directory) = directories.get(index) else {
                            break;
                        };
                        share.push((
                            index,
                            evidence::read(directory).map_err(|error| error.to_string()),
                        ));
                    }
                    share
                })
            })
            .collect();
        for share in shares {
            for (index, result) in share.join().expect("a capture reader") {
                read[index] = Some(result);
            }
        }
    });
    read.into_iter()
        .map(|result| result.expect("every capture read"))
        .collect()
}

/// Decode the read captures in venue groups. A venue's decoder keeps
/// process-global catalog state that replay installs before decoding, so every
/// capture of a venue stays on one share in capture order while other venues
/// run beside it. Results keep their capture index, so printing and counting
/// stay in capture order whatever order the shares finish.
fn decode_captures(corpora: &[Option<Corpus>]) -> Vec<Option<Result<CaptureDecode, String>>> {
    let mut venues: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
    for (index, corpus) in corpora.iter().enumerate() {
        if let Some(corpus) = corpus {
            venues.entry(corpus.venue as i32).or_default().push(index);
        }
    }
    let groups: Vec<Vec<usize>> = venues.into_values().collect();
    let next = AtomicUsize::new(0);
    let mut decoded: Vec<Option<Result<CaptureDecode, String>>> =
        (0..corpora.len()).map(|_| None).collect();
    thread::scope(|scope| {
        let shares: Vec<_> = (0..CAPTURE_SHARES.min(groups.len()))
            .map(|_| {
                scope.spawn(|| {
                    let mut share = Vec::new();
                    loop {
                        let group = next.fetch_add(1, Ordering::Relaxed);
                        let Some(indices) = groups.get(group) else {
                            break;
                        };
                        for &index in indices {
                            let corpus = corpora[index].as_ref().expect("a read capture");
                            share.push((index, decode_capture(corpus)));
                        }
                    }
                    share
                })
            })
            .collect();
        for share in shares {
            for (index, result) in share.join().expect("a capture share") {
                decoded[index] = Some(result);
            }
        }
    });
    decoded
}

fn decode(root: PathBuf, uses: Option<PathBuf>) -> Result<bool, Box<dyn std::error::Error>> {
    // Read and validate against the declared matrix before decoding, so a
    // malformed or stale inventory fails immediately.
    let uses = uses.as_deref().map(coverage::Uses::read).transpose()?;
    if let Some(uses) = uses.as_ref() {
        uses.validate()?;
    }
    let (directories, structural) = if root.join("manifest.toml").is_file() {
        (vec![root.clone()], Vec::new())
    } else {
        evidence::discover(&root)?
    };
    if directories.is_empty() && structural.is_empty() && rest_replay::discover(&root)?.is_empty() {
        return Err(format!("no captured corpora under {}", root.display()).into());
    }
    let mut failed = !structural.is_empty();
    for finding in &structural {
        println!("{finding}");
    }

    let mut corpora: Vec<Option<Corpus>> = Vec::with_capacity(directories.len());
    let mut read_errors: Vec<Option<String>> = Vec::with_capacity(directories.len());
    for result in read_captures(&directories) {
        match result {
            Ok(corpus) => {
                corpora.push(Some(corpus));
                read_errors.push(None);
            }
            Err(error) => {
                corpora.push(None);
                read_errors.push(Some(error));
            }
        }
    }
    let mut decoded = decode_captures(&corpora);

    let mut captures = Vec::new();
    let mut judged: BTreeMap<Rule, usize> = BTreeMap::new();
    let mut unjudged_total = 0_usize;
    for index in 0..directories.len() {
        let name = evidence::short_name(&directories[index]);
        if let Some(error) = &read_errors[index] {
            println!("{name:<20} ERROR {error}");
            failed = true;
            continue;
        }
        match decoded[index].take().expect("a decoded capture") {
            Ok(capture) => {
                let CaptureDecode {
                    output,
                    judged: capture_judged,
                    unjudged_total: capture_unjudged,
                    findings,
                    replay,
                    recorded,
                } = capture;
                print!("{output}");
                failed |= findings;
                for (rule, count) in capture_judged {
                    *judged.entry(rule).or_default() += count;
                }
                unjudged_total += capture_unjudged;
                let corpus = corpora[index].take().expect("a read capture");
                captures.push((corpus, replay, recorded));
            }
            Err(error) => {
                drop(corpora[index].take());
                println!("{name:<20} ERROR {error}");
                failed = true;
            }
        }
    }

    println!();
    println!("claims judged per rule, across both passes:");
    for rule in Rule::ALL {
        println!(
            "  {:<12}{:>10}",
            rule.label(),
            judged.get(&rule).copied().unwrap_or(0)
        );
    }
    println!("  not judged {unjudged_total:>10}");

    println!();
    println!("self-check: each applicable rule must report its defect in real decoded output");
    for (mutation, outcome) in selfcheck::run(&captures) {
        let status = match &outcome {
            selfcheck::Outcome::Caught {
                corpus,
                new_findings,
            } => format!("caught ({new_findings} new) in {corpus}"),
            selfcheck::Outcome::Missed { corpus } => {
                failed = true;
                format!("MISSED in {corpus}")
            }
            selfcheck::Outcome::NoSubject => "no subject in any capture: not judged".to_owned(),
        };
        println!(
            "  {:<12}{:<46}{status}",
            mutation.rule.label(),
            mutation.name
        );
    }

    println!();
    for line in coverage::report(&captures, uses.as_ref())? {
        println!("{line}");
    }

    println!();
    failed |= rest::run(&root)?;
    Ok(failed)
}

/// The executable's command line: one entry per registered tier and the
/// arguments that tier takes.
const USAGE: &str = "usage: exi-suite decode [corpora [uses]] | agreement [corpora] | binary <exi> [corpus] | sdk <exi> [corpus]";

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(command) = args.next() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    // The registry is the command list: a tier the compiled projection does
    // not name is not dispatched, whatever an argument says.
    if !registry::tiers()
        .iter()
        .any(|tier| tier.name == command.as_str())
    {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }
    match command.as_str() {
        "decode" => {
            let root = args
                .next()
                .map_or_else(|| PathBuf::from("corpora"), PathBuf::from);
            let uses = args.next().map(PathBuf::from);
            match decode(root, uses) {
                Ok(false) => ExitCode::SUCCESS,
                Ok(true) => {
                    println!("\nEXI decode tier: FAILED");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    eprintln!("exi-suite: {error}");
                    ExitCode::from(2)
                }
            }
        }
        "agreement" => {
            let root = args
                .next()
                .map_or_else(|| PathBuf::from("corpora"), PathBuf::from);
            match agreement::run(&root) {
                Ok(false) => ExitCode::SUCCESS,
                Ok(true) => {
                    println!("\nEXI agreement tier: FAILED");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    eprintln!("exi-suite: {error}");
                    ExitCode::from(2)
                }
            }
        }
        tier @ ("binary" | "sdk") => {
            let Some(exi) = args.next().map(PathBuf::from) else {
                eprintln!("usage: exi-suite {tier} <exi> [corpus]");
                return ExitCode::from(2);
            };
            let corpus = args
                .next()
                .map_or_else(|| PathBuf::from("corpora"), PathBuf::from);
            if args.next().is_some() {
                eprintln!("usage: exi-suite {tier} <exi> [corpus]");
                return ExitCode::from(2);
            }
            match if tier == "sdk" {
                sdk::run(exi, corpus)
            } else {
                binary::run(exi, corpus)
            } {
                Ok(false) => ExitCode::SUCCESS,
                Ok(true) => {
                    println!("\nEXI {tier} tier: FAILED");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    eprintln!("exi-suite: {error}");
                    ExitCode::from(2)
                }
            }
        }
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}
