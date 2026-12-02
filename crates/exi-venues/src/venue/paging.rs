//! History iteration over a venue-provided continuation, to the venue's end.

use std::collections::BTreeSet;
use std::future::Future;

use super::dispatch::{caller_deadline_failure, decode_error, dependency_failure};
use super::language::{CallScope, DispatchFailure};

#[derive(Debug, Clone, Copy)]
pub enum HistoryFailure {
    Decode,
    Dependency,
}

impl HistoryFailure {
    fn failure(self) -> DispatchFailure {
        match self {
            Self::Decode => decode_error(None, None),
            Self::Dependency => dependency_failure(None),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum HistoryCursorRule {
    Unique {
        empty_token_ends: bool,
        repeated: HistoryFailure,
    },
    VenueProgress,
}

#[derive(Debug, Clone, Copy)]
pub struct HistoryPaging {
    pub cursor_rule: HistoryCursorRule,
    pub check_deadline: bool,
}

pub struct HistoryPage<S, C> {
    pub state: S,
    pub next: Option<C>,
}

impl<S> HistoryPage<S, Option<String>> {
    pub fn token(state: S, next: Option<String>, policy: HistoryPaging) -> Self {
        let empty_token_ends = matches!(
            policy.cursor_rule,
            HistoryCursorRule::Unique {
                empty_token_ends: true,
                ..
            }
        );
        let next = next
            .filter(|token| !empty_token_ends || !token.is_empty())
            .map(Some);
        Self { state, next }
    }
}

pub async fn page_history<S, C, F, Fut>(
    policy: HistoryPaging,
    caller: CallScope<'_>,
    mut cursor: C,
    mut state: S,
    mut read: F,
) -> Result<S, DispatchFailure>
where
    C: Clone + Ord,
    F: FnMut(C, S) -> Fut,
    Fut: Future<Output = Result<HistoryPage<S, C>, DispatchFailure>>,
{
    let mut seen = BTreeSet::new();
    loop {
        if policy.check_deadline && caller.deadline_elapsed() {
            return Err(caller_deadline_failure());
        }
        let page = read(cursor.clone(), state).await?;
        state = page.state;
        let Some(next) = page.next else {
            return Ok(state);
        };
        match policy.cursor_rule {
            HistoryCursorRule::Unique { repeated, .. } => {
                if !seen.insert(next.clone()) {
                    return Err(repeated.failure());
                }
            }
            // A page number, offset or time that does not move forward
            // would read the same rows again.
            HistoryCursorRule::VenueProgress => {
                if next <= cursor {
                    return Err(dependency_failure(None));
                }
            }
        }
        cursor = next;
    }
}
