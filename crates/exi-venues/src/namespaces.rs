//! The client-order-ID prefixes consumers register. A namespace holds a set of
//! prefixes per venue and owns every client order ID on that venue that starts
//! with one of them.

use exi_contract::v1;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

/// Two namespaces' prefixes on one venue where one starts with the other, so
/// an ID under both would have two owners.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Overlap {
    pub venue: v1::ExiVenue,
    pub prefix: String,
    pub namespace: String,
    pub other_prefix: String,
    pub other_namespace: String,
}

impl fmt::Display for Overlap {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "prefix {:?} of namespace {} overlaps prefix {:?} of namespace {} at {}",
            self.prefix,
            self.namespace,
            self.other_prefix,
            self.other_namespace,
            exi_contract::venue_label(self.venue),
        )
    }
}

/// One table of registrations: per venue, each prefix and the namespace that
/// holds it. No two namespaces' prefixes on one venue overlap; one namespace's
/// own prefixes may nest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Registrations {
    by_venue: BTreeMap<i32, BTreeMap<String, String>>,
}

impl Registrations {
    /// The table `(venue, prefix, namespace)` rows describe, refused at the
    /// first row that overlaps another namespace's prefix.
    pub fn from_rows(
        rows: impl IntoIterator<Item = (v1::ExiVenue, String, String)>,
    ) -> Result<Self, Overlap> {
        let mut registrations = Self::default();
        for (venue, prefix, namespace) in rows {
            if let Some(overlap) = registrations.overlap(venue, &prefix, &namespace) {
                return Err(overlap);
            }
            registrations
                .by_venue
                .entry(venue as i32)
                .or_default()
                .insert(prefix, namespace);
        }
        Ok(registrations)
    }

    /// Another namespace's prefix on `venue` that starts with `prefix`, or
    /// that `prefix` starts with, an equal prefix included.
    #[must_use]
    pub fn overlap(&self, venue: v1::ExiVenue, prefix: &str, namespace: &str) -> Option<Overlap> {
        self.by_venue
            .get(&(venue as i32))?
            .iter()
            .find(|(held, owner)| {
                owner.as_str() != namespace
                    && (held.starts_with(prefix) || prefix.starts_with(held.as_str()))
            })
            .map(|(held, owner)| Overlap {
                venue,
                prefix: prefix.to_owned(),
                namespace: namespace.to_owned(),
                other_prefix: held.clone(),
                other_namespace: owner.clone(),
            })
    }

    /// The namespace that owns `client_order_id` on `venue`: the holder of a
    /// prefix the ID starts with, or the foreign namespace when none does.
    /// Prefixes of different namespaces never overlap, so every prefix an ID
    /// starts with names the same namespace.
    #[must_use]
    pub fn owner(&self, venue: i32, client_order_id: &str) -> &str {
        self.by_venue
            .get(&venue)
            .and_then(|prefixes| {
                prefixes
                    .iter()
                    .find(|(prefix, _)| client_order_id.starts_with(prefix.as_str()))
            })
            .map_or(exi_contract::FOREIGN_NAMESPACE, |(_, namespace)| {
                namespace.as_str()
            })
    }

    /// The namespace that holds exactly `prefix` on `venue`.
    #[must_use]
    pub fn holder(&self, venue: v1::ExiVenue, prefix: &str) -> Option<&str> {
        self.by_venue
            .get(&(venue as i32))?
            .get(prefix)
            .map(String::as_str)
    }

    /// Whether `namespace` holds another prefix on `venue` that `prefix`
    /// strictly starts with, so every client order ID under `prefix` also
    /// starts with the one that remains and keeps its owner.
    #[must_use]
    pub fn covers_without(&self, venue: v1::ExiVenue, prefix: &str, namespace: &str) -> bool {
        self.by_venue.get(&(venue as i32)).is_some_and(|prefixes| {
            prefixes.iter().any(|(held, owner)| {
                owner == namespace && held != prefix && prefix.starts_with(held.as_str())
            })
        })
    }

    /// Every prefix `namespace` holds, ordered by venue and prefix.
    #[must_use]
    pub fn of(&self, namespace: &str) -> Vec<(v1::ExiVenue, String)> {
        self.by_venue
            .iter()
            .filter_map(|(venue, prefixes)| {
                v1::ExiVenue::try_from(*venue)
                    .ok()
                    .map(|venue| (venue, prefixes))
            })
            .flat_map(|(venue, prefixes)| {
                prefixes
                    .iter()
                    .filter(|(_, owner)| owner.as_str() == namespace)
                    .map(move |(prefix, _)| (venue, prefix.clone()))
            })
            .collect()
    }
}

/// The current registrations, shared by everything that reads them. A change
/// replaces the whole table, so a reader sees one table or the next, never a
/// mix of both.
#[derive(Debug, Clone, Default)]
pub struct Namespaces(Arc<RwLock<Arc<Registrations>>>);

impl Namespaces {
    /// The namespace that owns `client_order_id` on `venue` under the
    /// registrations held now.
    #[must_use]
    pub fn owner(&self, venue: i32, client_order_id: &str) -> String {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .owner(venue, client_order_id)
            .to_owned()
    }

    #[must_use]
    pub fn current(&self) -> Arc<Registrations> {
        Arc::clone(&self.0.read().unwrap_or_else(PoisonError::into_inner))
    }

    pub fn replace(&self, registrations: Registrations) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(registrations);
    }
}

#[cfg(test)]
mod tests {
    use super::Registrations;
    use exi_contract::v1::ExiVenue;

    #[test]
    fn covers_without_recognizes_nested_same_namespace_prefix() {
        let table = Registrations::from_rows([
            (ExiVenue::Binance, "ab".to_owned(), "alpha".to_owned()),
            (ExiVenue::Binance, "abc".to_owned(), "alpha".to_owned()),
            (ExiVenue::Binance, "xy".to_owned(), "beta".to_owned()),
        ])
        .unwrap();
        assert!(table.covers_without(ExiVenue::Binance, "abc", "alpha"));
        assert!(!table.covers_without(ExiVenue::Binance, "ab", "alpha"));
        assert!(!table.covers_without(ExiVenue::Binance, "xy", "beta"));
        assert!(!table.covers_without(ExiVenue::Bybit, "abc", "alpha"));
    }
}
