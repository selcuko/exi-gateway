//! What the suite judged, against everything EXI declares. A declared ability
//! with no evidence is printed as such, so a gap is visible rather than green.

use crate::evidence::Corpus;
use crate::replay::Replay;
use crate::rules::{family_label, Judgement};
use exi_contract::{
    market_label, public_matrix, public_matrix::PublicFamilyDeclarationState, v1, venue_label,
};
use exi_venues::venue_registry;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// A deployment's use inventory: which of its consumers use which matrix
/// cells, and which supported cells are explicitly left unused. EXI knows no
/// consumer, so the matrix prints a use column only when a deployment supplies
/// one.
pub struct Uses {
    path: PathBuf,
    consumers: Vec<Consumer>,
    unused: BTreeMap<String, BTreeSet<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UsesFile {
    consumer: Vec<Consumer>,
    /// Supported cells explicitly declared unused by every consumer, keyed by
    /// `"<venue> <market>"` in the matrix's own labels.
    #[serde(default)]
    unused: BTreeMap<String, BTreeSet<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Consumer {
    /// One token, printed in the use column.
    label: String,
    /// One-line description, printed once below the matrix.
    description: String,
    /// The capabilities the consumer uses, keyed by `"<venue> <market>"` in
    /// the matrix's own labels.
    cells: BTreeMap<String, BTreeSet<String>>,
}

impl Uses {
    pub fn read(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("use inventory {}: {error}", path.display()))?;
        let file: UsesFile = toml::from_str(&text)
            .map_err(|error| format!("use inventory {}: {error}", path.display()))?;
        if file.consumer.is_empty() {
            return Err(format!(
                "use inventory {}: must declare at least one consumer",
                path.display()
            ));
        }
        let mut labels = BTreeSet::new();
        for consumer in &file.consumer {
            // A label is one column token; `unused` and `unlisted` are
            // reserved matrix markers.
            if consumer.label.is_empty()
                || consumer.label == "unused"
                || consumer.label == "unlisted"
                || !consumer
                    .label
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
            {
                return Err(format!(
                    "use inventory {}: label {:?} must be lowercase letters, digits and hyphens, and not `unused` or `unlisted`",
                    path.display(),
                    consumer.label
                ));
            }
            if !labels.insert(consumer.label.as_str()) {
                return Err(format!(
                    "use inventory {}: label {} appears twice",
                    path.display(),
                    consumer.label
                ));
            }
            if consumer.description.contains('\n') || consumer.description.contains('\r') {
                return Err(format!(
                    "use inventory {}: consumer {} description must be a single line",
                    path.display(),
                    consumer.label
                ));
            }
            if consumer.cells.values().all(BTreeSet::is_empty) {
                return Err(format!(
                    "use inventory {}: consumer {} lists no cells",
                    path.display(),
                    consumer.label
                ));
            }
            for (scope, capabilities) in &consumer.cells {
                if let Some(unused_caps) = file.unused.get(scope) {
                    for capability in capabilities {
                        if unused_caps.contains(capability) {
                            return Err(format!(
                                "use inventory {}: {scope} {capability} appears in both consumer {} and unused",
                                path.display(),
                                consumer.label
                            ));
                        }
                    }
                }
            }
        }
        Ok(Self {
            path: path.to_owned(),
            consumers: file.consumer,
            unused: file.unused,
        })
    }

    /// Validate that every cell named by the inventory exists in the declared
    /// matrix. Runs before capture decoding so a stale or misspelled entry
    /// fails immediately.
    pub fn validate(&self) -> Result<(), String> {
        let rows = declared_rows();
        self.validate_against(&rows)
    }

    fn validate_against(&self, rows: &[MatrixRow]) -> Result<(), String> {
        let printed: BTreeSet<(String, &str)> = rows
            .iter()
            .map(|row| (row.scope(), row.capability.as_str()))
            .collect();
        for consumer in &self.consumers {
            for (scope, capabilities) in &consumer.cells {
                for capability in capabilities {
                    if !printed.contains(&(scope.clone(), capability.as_str())) {
                        return Err(format!(
                            "use inventory {}: {} lists {scope} {capability}, which the matrix does not print",
                            self.path.display(),
                            consumer.label
                        ));
                    }
                }
            }
        }
        for (scope, capabilities) in &self.unused {
            for capability in capabilities {
                if !printed.contains(&(scope.clone(), capability.as_str())) {
                    return Err(format!(
                        "use inventory {}: unused lists {scope} {capability}, which the matrix does not print",
                        self.path.display()
                    ));
                }
            }
        }
        Ok(())
    }

    /// Each row's use: the labels of the consumers that list its cell,
    /// `unused` when explicitly marked unused (or not supported), or
    /// `unlisted` when a supported cell is in neither `consumer` nor `unused`.
    fn column(&self, rows: &[MatrixRow]) -> Result<Vec<String>, String> {
        self.validate_against(rows)?;
        Ok(rows
            .iter()
            .map(|row| {
                let scope = row.scope();
                let labels: Vec<&str> = self
                    .consumers
                    .iter()
                    .filter(|consumer| {
                        consumer
                            .cells
                            .get(&scope)
                            .is_some_and(|capabilities| capabilities.contains(&row.capability))
                    })
                    .map(|consumer| consumer.label.as_str())
                    .collect();
                if !labels.is_empty() {
                    labels.join(",")
                } else if self
                    .unused
                    .get(&scope)
                    .is_some_and(|capabilities| capabilities.contains(&row.capability))
                    || row.state != "supported"
                {
                    "unused".to_owned()
                } else {
                    "unlisted".to_owned()
                }
            })
            .collect())
    }
}

struct MatrixRow {
    venue: &'static str,
    market: &'static str,
    capability: String,
    state: &'static str,
    evidence: String,
    issue: u32,
    citation: &'static str,
}

impl MatrixRow {
    fn scope(&self) -> String {
        format!("{} {}", self.venue, self.market)
    }

    /// `uses` is the padded use column, or empty when no inventory was given.
    fn render(&self, uses: &str, evidence_width: usize) -> String {
        let audit = if self.citation.is_empty() {
            format!("#{}", self.issue)
        } else {
            format!("#{} {}", self.issue, self.citation)
        };
        format!(
            "  {:<9}{:<8}{:<24}{:<12}{uses}{:<evidence_width$}{}",
            self.venue, self.market, self.capability, self.state, self.evidence, audit,
        )
    }
}

fn audit_issue(venue: v1::ExiVenue) -> u32 {
    match venue {
        v1::ExiVenue::Binance => 3570,
        v1::ExiVenue::Bybit => 3567,
        v1::ExiVenue::Coinbase => 3560,
        v1::ExiVenue::Gateio => 3561,
        v1::ExiVenue::Kraken => 3571,
        v1::ExiVenue::Kucoin => 3562,
        v1::ExiVenue::Mexc => 3565,
        v1::ExiVenue::Okx => 3569,
        v1::ExiVenue::Unspecified => unreachable!("the registry has no unspecified venue"),
    }
}

fn unsupported_citation(venue: v1::ExiVenue) -> &'static str {
    match venue {
        v1::ExiVenue::Binance => venue_registry::binance::declaration::PUBLIC_UNSUPPORTED_CITATION,
        v1::ExiVenue::Bybit => venue_registry::bybit::declaration::PUBLIC_UNSUPPORTED_CITATION,
        v1::ExiVenue::Coinbase => {
            venue_registry::coinbase::declaration::PUBLIC_UNSUPPORTED_CITATION
        }
        v1::ExiVenue::Gateio => venue_registry::gateio::declaration::PUBLIC_UNSUPPORTED_CITATION,
        v1::ExiVenue::Kraken => venue_registry::kraken::declaration::PUBLIC_UNSUPPORTED_CITATION,
        v1::ExiVenue::Kucoin => venue_registry::kucoin::declaration::PUBLIC_UNSUPPORTED_CITATION,
        v1::ExiVenue::Mexc => venue_registry::mexc::declaration::PUBLIC_UNSUPPORTED_CITATION,
        v1::ExiVenue::Okx => venue_registry::okx::declaration::PUBLIC_UNSUPPORTED_CITATION,
        v1::ExiVenue::Unspecified => unreachable!("the registry has no unspecified venue"),
    }
}

fn category_matrix(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    catalog_evidence: bool,
) -> Vec<MatrixRow> {
    let declaration = venue_registry::declaration(venue);
    let market_declaration = declaration
        .market(market)
        .expect("the matrix iterates declared venue markets");
    let supports = |operation| market_declaration.operations.contains(&operation);
    let stage_one = matches!(venue, v1::ExiVenue::Binance | v1::ExiVenue::Bybit);
    let private = supports(v1::ExecutionOperation::Balances)
        || supports(v1::ExecutionOperation::Positions)
        || supports(v1::ExecutionOperation::ListOpenOrders)
        || supports(v1::ExecutionOperation::Fills);
    let commands = supports(v1::ExecutionOperation::PlaceOrder)
        || supports(v1::ExecutionOperation::EditOrder)
        || supports(v1::ExecutionOperation::CancelOrder)
        || supports(v1::ExecutionOperation::CancelAllOrders)
        || supports(v1::ExecutionOperation::CancelReplaceOrder)
        || supports(v1::ExecutionOperation::Transfer);
    let account_reads = supports(v1::ExecutionOperation::AccountSnapshot)
        || supports(v1::ExecutionOperation::Balances)
        || supports(v1::ExecutionOperation::Positions)
        || supports(v1::ExecutionOperation::QueryOrder)
        || supports(v1::ExecutionOperation::ListOpenOrders)
        || supports(v1::ExecutionOperation::Fills)
        || supports(v1::ExecutionOperation::FundingIncome);
    let margin_terms = market == v1::MarketType::Futures
        && venue_registry::venue(venue)
            .expect("a declaration has a venue adapter")
            .margin_terms()
            .is_some();
    let issue = audit_issue(venue);
    let mut rows = Vec::new();
    let mut push = |capability: &str, state: &'static str, evidence: &str| {
        rows.push(MatrixRow {
            venue: venue_label(venue),
            market: market_label(market),
            capability: capability.to_owned(),
            state,
            evidence: evidence.to_owned(),
            issue,
            citation: "",
        });
    };

    push(
        "catalog",
        "supported",
        if catalog_evidence { "capture" } else { "none" },
    );
    push(
        "execution_constraints",
        if supports(v1::ExecutionOperation::ExecutionConstraints) {
            "supported"
        } else if market_declaration.operations.is_empty() {
            // A market the venue declares market-data only has no execution to
            // judge, so its absent execution constraints are not a gap.
            "unsupported"
        } else {
            "missing"
        },
        "none",
    );
    push(
        "margin_terms",
        if market == v1::MarketType::Spot {
            "unsupported"
        } else if margin_terms {
            "supported"
        } else {
            "missing"
        },
        "none",
    );
    push(
        "fee_rates",
        if stage_one {
            if supports(v1::ExecutionOperation::FeeRates) {
                "supported"
            } else {
                "missing"
            }
        } else {
            "excluded"
        },
        "none",
    );
    push("history_readers", "supported", "REST corpus");
    push(
        "private_frames",
        if stage_one {
            if private {
                "supported"
            } else {
                "missing"
            }
        } else {
            "excluded"
        },
        "none",
    );
    push(
        "commands",
        if stage_one {
            if commands {
                "supported"
            } else {
                "missing"
            }
        } else {
            "excluded"
        },
        "none",
    );
    push(
        "account_reads",
        if stage_one {
            if account_reads {
                "supported"
            } else {
                "missing"
            }
        } else {
            "excluded"
        },
        "none",
    );
    rows
}

fn declared_rows() -> Vec<MatrixRow> {
    matrix_rows(&[])
}

fn matrix_rows(captures: &[(Corpus, Replay, Judgement)]) -> Vec<MatrixRow> {
    let mut rows = Vec::new();
    for declaration in venue_registry::declarations() {
        let venue = declaration.venue;
        for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
            let mut published: BTreeMap<i32, usize> = BTreeMap::new();
            let mut catalog_evidence = false;
            for (corpus, replay, judgement) in captures {
                if corpus.venue != venue || corpus.market != market {
                    continue;
                }
                for (family, count) in &judgement.family_events {
                    *published.entry(*family).or_default() += count;
                }
                catalog_evidence |= matches!(replay.catalog, Some(Ok(_)));
            }

            rows.extend(category_matrix(venue, market, catalog_evidence));
            let mut public_rows = Vec::new();
            for family in public_matrix::PUBLIC_EVENT_FAMILIES {
                let (state, support) = match public_matrix::declared_state(venue, market, family) {
                    Some(PublicFamilyDeclarationState::Supported(support)) => {
                        ("supported", Some(support))
                    }
                    Some(PublicFamilyDeclarationState::Missing) => ("missing", None),
                    Some(PublicFamilyDeclarationState::Unsupported) => ("unsupported", None),
                    None => panic!(
                        "unstated public-family cell: {} {} {}",
                        venue_label(venue),
                        market_label(market),
                        family_label(family),
                    ),
                };
                let observed = published.get(&(family as i32)).copied().unwrap_or(0);
                let evidence = if observed > 0 {
                    format!("capture:{observed}")
                } else if support.is_some_and(|value| value.rest_supplement) {
                    "REST supplement not retained".to_owned()
                } else {
                    "none".to_owned()
                };
                let citation = if state == "unsupported" {
                    unsupported_citation(venue)
                } else {
                    ""
                };
                public_rows.push(MatrixRow {
                    venue: venue_label(venue),
                    market: market_label(market),
                    capability: format!("public.{}", family_label(family)),
                    state,
                    evidence,
                    issue: audit_issue(venue),
                    citation,
                });
            }
            rows.extend(public_rows);
        }
    }
    rows
}

fn matrix(
    captures: &[(Corpus, Replay, Judgement)],
    uses: Option<&Uses>,
) -> Result<Vec<String>, String> {
    let rows = matrix_rows(captures);
    let evidence_width = rows
        .iter()
        .map(|row| row.evidence.len())
        .max()
        .unwrap_or_default();
    // Without an inventory the matrix has no use column.
    let column = uses.map(|uses| uses.column(&rows)).transpose()?;
    let use_width = column
        .iter()
        .flatten()
        .map(String::len)
        .chain(["use".len()])
        .max()
        .unwrap_or_default()
        + 1;
    let pad = |value: &str| {
        if column.is_some() {
            format!("{value:<use_width$}")
        } else {
            String::new()
        }
    };
    let mut lines = vec![
        "matrix: venue x market x capability".to_owned(),
        format!(
            "  {:<9}{:<8}{:<24}{:<12}{}{:<evidence_width$}audit/citation",
            "venue",
            "market",
            "capability",
            "state",
            pad("use"),
            "evidence"
        ),
    ];
    for (index, row) in rows.iter().enumerate() {
        let value = column.as_ref().map_or("", |column| column[index].as_str());
        lines.push(row.render(&pad(value), evidence_width));
    }
    lines.push("matrix: complete (no unstated cells)".to_owned());
    if let Some(uses) = uses {
        for consumer in &uses.consumers {
            lines.push(format!("use {}: {}", consumer.label, consumer.description));
        }
    }
    Ok(lines)
}

pub fn report(
    captures: &[(Corpus, Replay, Judgement)],
    uses: Option<&Uses>,
) -> Result<Vec<String>, String> {
    let mut lines = matrix(captures, uses)?;
    lines.push(String::new());
    lines.push("coverage: observed public WebSocket families, by venue and market".to_owned());
    let mut catalogs: BTreeSet<String> = BTreeSet::new();
    for declaration in venue_registry::declarations() {
        let venue = declaration.venue;
        for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
            let declared: Vec<_> = public_matrix::supported_families(venue, market)
                .iter()
                .filter(|support| support.websocket)
                .map(|support| support.family)
                .collect();
            if declared.is_empty() {
                continue;
            }
            let mut published: BTreeMap<i32, usize> = BTreeMap::new();
            let mut captured = false;
            for (corpus, replay, judgement) in captures {
                if corpus.venue != venue || corpus.market != market {
                    continue;
                }
                captured = true;
                for (family, count) in &judgement.family_events {
                    *published.entry(*family).or_default() += count;
                }
                if matches!(replay.catalog, Some(Ok(_))) {
                    catalogs.insert(format!("{} {}", venue_label(venue), market_label(market)));
                }
            }
            let evidenced = |family: &v1::EventFamily| {
                published
                    .get(&(*family as i32))
                    .is_some_and(|count| *count > 0)
            };
            let observed = declared.iter().filter(|family| evidenced(family)).count();
            let missing: Vec<String> = declared
                .iter()
                .filter(|family| !evidenced(family))
                .map(|family| family_label(*family))
                .collect();
            let detail = if !captured {
                "no capture".to_owned()
            } else if missing.is_empty() {
                String::new()
            } else {
                format!("no evidence: {}", missing.join(" "))
            };
            lines.push(format!(
                "  {:<9}{:<8}{:>2}/{:<3} {detail}",
                venue_label(venue),
                market_label(market),
                observed,
                declared.len()
            ));
        }
    }
    lines.push("coverage: other abilities".to_owned());
    lines.push(format!(
        "  catalog decoding: judged for {}",
        if catalogs.is_empty() {
            "none".to_owned()
        } else {
            catalogs.into_iter().collect::<Vec<_>>().join(", ")
        }
    ));
    lines.push(
        "  REST history readers: judged by the REST pass below; legacy REST supplement frames: not judged"
            .to_owned(),
    );
    lines.push(
        "  execution, private streams, credentials: outside the suite (no private evidence)"
            .to_owned(),
    );
    Ok(lines)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn write_temp_uses(contents: &str) -> PathBuf {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "exi-suite-uses-test-{}-{id}.toml",
            std::process::id()
        ));
        std::fs::write(&path, contents).expect("write temp uses file");
        path
    }

    #[test]
    fn uses_read_refuses_empty_consumer_list_empty_cells_multiline_and_overlap() {
        for (label, body, needle) in [
            ("empty consumers", "consumer = []\n", "at least one consumer"),
            (
                "empty cells",
                "[[consumer]]\nlabel = \"app\"\ndescription = \"one\"\n[consumer.cells]\n",
                "lists no cells",
            ),
            (
                "multiline description",
                "[[consumer]]\nlabel = \"app\"\ndescription = \"line1\\nline2\"\n[consumer.cells]\n\"binance spot\" = [\"catalog\"]\n",
                "single line",
            ),
            (
                "reserved unlisted label",
                "[[consumer]]\nlabel = \"unlisted\"\ndescription = \"one\"\n[consumer.cells]\n\"binance spot\" = [\"catalog\"]\n",
                "not `unused` or `unlisted`",
            ),
            (
                "overlap with unused",
                "[[consumer]]\nlabel = \"app\"\ndescription = \"one\"\n[consumer.cells]\n\"binance spot\" = [\"catalog\"]\n[unused]\n\"binance spot\" = [\"catalog\"]\n",
                "appears in both",
            ),
        ] {
            let path = write_temp_uses(body);
            let error = Uses::read(&path)
                .err()
                .unwrap_or_else(|| panic!("{label}: expected refusal"));
            let _ = std::fs::remove_file(&path);
            assert!(
                error.contains(needle),
                "{label}: expected {needle:?} in {error:?}"
            );
        }
    }

    #[test]
    fn uses_validate_refuses_unknown_cell_before_decoding_and_marks_unlisted_vs_unused() {
        let stale = write_temp_uses(
            "[[consumer]]\nlabel = \"app\"\ndescription = \"one\"\n[consumer.cells]\n\"binance spot\" = [\"no_such_cell\"]\n",
        );
        let uses = Uses::read(&stale).expect("parse stale uses");
        let _ = std::fs::remove_file(&stale);
        let err = uses.validate().expect_err("stale cell must fail validate");
        assert!(err.contains("no_such_cell"), "unexpected error: {err}");

        let partial = write_temp_uses(
            "[[consumer]]\nlabel = \"app\"\ndescription = \"one\"\n[consumer.cells]\n\"binance spot\" = [\"catalog\"]\n[unused]\n\"binance spot\" = [\"public.ticker_stats\"]\n",
        );
        let uses = Uses::read(&partial).expect("parse partial uses");
        let _ = std::fs::remove_file(&partial);
        uses.validate().expect("valid partial uses");
        let rows = declared_rows();
        let col = uses.column(&rows).expect("build use column");
        let find = |venue: &str, market: &str, cap: &str| {
            rows.iter()
                .zip(col.iter())
                .find(|(row, _)| {
                    row.venue == venue && row.market == market && row.capability == cap
                })
                .map(|(_, value)| value.as_str())
                .expect("row must exist")
        };
        assert_eq!(find("binance", "spot", "catalog"), "app");
        assert_eq!(find("binance", "spot", "public.ticker_stats"), "unused");
        assert_eq!(find("binance", "spot", "public.trade"), "unlisted");
    }

    #[test]
    fn a_market_without_execution_does_not_report_execution_constraints_missing() {
        let rows = declared_rows();
        let state = |venue: &str, market: &str| {
            rows.iter()
                .find(|row| {
                    row.venue == venue
                        && row.market == market
                        && row.capability == "execution_constraints"
                })
                .map(|row| row.state)
                .expect("execution_constraints row exists")
        };
        assert_eq!(state("kucoin", "futures"), "unsupported");
        assert_eq!(state("binance", "spot"), "supported");
    }
}
