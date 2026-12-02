//! Member resolution: which unit a path, an operation or a budget names.
//!
//! A unit's members are item paths, operation names or module globs ending in
//! `::*`. An item belongs to the unit whose member names it most specifically:
//! an exact member before a glob, and a longer glob before a shorter one. A
//! claim names its unit by an item path or an operation; a budget's units list
//! names a unit by its id or by such a path. [`grades`] states each unit's
//! grade from the claims that resolve to it.

use super::model::{Claim, Grade, Group, Map, Unit};
use std::collections::{BTreeMap, HashMap};

/// How specifically `member` names `path`: an exact match ranks above a
/// prefix glob, and a longer prefix ranks above a shorter one.
pub fn specificity(member: &str, path: &str) -> Option<(u8, usize)> {
    if member == path {
        return Some((1, member.len()));
    }
    let prefix = member.strip_suffix('*')?;
    path.starts_with(prefix).then_some((0, prefix.len()))
}

/// The inventory's members, indexed to find the unit an item belongs to.
#[derive(Debug)]
pub struct Members<'a> {
    units: Vec<&'a Unit>,
    exact: HashMap<&'a str, usize>,
    globs: Vec<(&'a str, usize)>,
}

impl<'a> Members<'a> {
    pub fn new(groups: &'a [Group]) -> Self {
        let mut members = Self {
            units: Vec::new(),
            exact: HashMap::new(),
            globs: Vec::new(),
        };
        for group in groups {
            for unit in &group.units {
                let index = members.units.len();
                members.units.push(unit);
                for member in &unit.members {
                    if member.ends_with("::*") {
                        members.globs.push((member.as_str(), index));
                    } else {
                        members.exact.entry(member.as_str()).or_insert(index);
                    }
                }
            }
        }
        members
    }

    /// The unit whose member names `path` most specifically.
    pub fn unit_of(&self, path: &str) -> Option<&'a Unit> {
        self.index_of(path).map(|index| self.units[index])
    }

    fn index_of(&self, path: &str) -> Option<usize> {
        if let Some(index) = self.exact.get(path) {
            return Some(*index);
        }
        self.globs
            .iter()
            .filter_map(|(member, index)| specificity(member, path).map(|rank| (rank, *index)))
            .max_by_key(|(rank, _)| *rank)
            .map(|(_, index)| index)
    }

    /// The member of `unit` that names `path` most specifically.
    pub(crate) fn winning_member(&self, path: &str) -> Option<&'a str> {
        let unit = self.unit_of(path)?;
        unit.members
            .iter()
            .filter_map(|member| specificity(member, path).map(|rank| (rank, member.as_str())))
            .max_by_key(|(rank, _)| *rank)
            .map(|(_, member)| member)
    }

    /// The unit with this id.
    pub fn unit_by_id(&self, id: &str) -> Option<&'a Unit> {
        self.units.iter().copied().find(|unit| unit.id == id)
    }

    /// The unit a budget's units list names: by its id, or by an item path or
    /// operation, as a claim names it.
    pub fn budgeted(&self, name: &str) -> Option<&'a Unit> {
        self.unit_by_id(name).or_else(|| self.unit_of(name))
    }
}

/// Every unit.
pub fn units(groups: &[Group]) -> impl Iterator<Item = &Unit> {
    groups.iter().flat_map(|group| group.units.iter())
}

/// Every claim in tier then external order.
fn all_claims(map: &Map) -> impl Iterator<Item = &Claim> {
    let tiers = map
        .tiers
        .iter()
        .flat_map(|tier| tier.scenarios.iter())
        .flat_map(|scenario| scenario.claim.iter());
    let external = map
        .external
        .iter()
        .flat_map(|external| external.entries.iter())
        .flat_map(|entry| entry.claim.iter());
    tiers.chain(external)
}

/// Each unit's grade, from the claims that name it: the highest any claim
/// gives it, whether the claim is a tier's or an external suite's.
pub fn grades<'a>(map: &'a Map, members: &Members<'a>) -> BTreeMap<&'a str, Grade> {
    let mut grades: BTreeMap<&'a str, Grade> = BTreeMap::new();
    for claim in all_claims(map) {
        if let Some(unit) = members.unit_of(&claim.unit) {
            let grade = grades.entry(unit.id.as_str()).or_insert(claim.grade);
            *grade = (*grade).max(claim.grade);
        }
    }
    grades
}
