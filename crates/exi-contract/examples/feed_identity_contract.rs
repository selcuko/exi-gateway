//! Emit the generated-language FeedId/FeedKey semantic manifest.
//!
//! The exporter observes the real Rust formatter and `ValidateContract`
//! implementation. Generated SDKs consume its output; they do not carry a
//! handwritten copy of the family/parameter matrix.

use exi_contract::v1;
use exi_contract::{
    family_name, format_feed_id, format_instrument_id, market_label, venue_label, ValidateContract,
    CONTRACT_VERSION, CONTRACT_VERSION_MAJOR, DESCRIPTOR_SHA256, FILE_DESCRIPTOR_SET,
};
use prost::Message;
use prost_types::{DescriptorProto, EnumDescriptorProto, FieldDescriptorProto, FileDescriptorSet};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::error::Error;

const DEPTH_LEVELS_BIT: u8 = 1 << 0;
const INTERVAL_BIT: u8 = 1 << 1;
const AGGREGATION_CADENCE_BIT: u8 = 1 << 2;
const SNAPSHOT_CADENCE_BIT: u8 = 1 << 3;
const DEPTH_EXTENT_BIT: u8 = 1 << 4;
const ALL_PARAMETER_BITS: u8 = DEPTH_LEVELS_BIT
    | INTERVAL_BIT
    | AGGREGATION_CADENCE_BIT
    | SNAPSHOT_CADENCE_BIT
    | DEPTH_EXTENT_BIT;

const SAMPLE_SYMBOL: &str = "ETHUSDT";
const SAMPLE_DEPTH_LEVELS: u32 = 37;
const SAMPLE_INTERVAL: &str = "Q7";
const SAMPLE_AGGREGATION_NS: u64 = 41;
const SAMPLE_SNAPSHOT_NS: u64 = 43;

fn main() -> Result<(), Box<dyn Error>> {
    let manifest = build_manifest()?;
    println!("{}", serde_json::to_string_pretty(&manifest)?);
    Ok(())
}

fn build_manifest() -> Result<Value, Box<dyn Error>> {
    let descriptor = FileDescriptorSet::decode(FILE_DESCRIPTOR_SET)?;
    let venue_descriptor = enum_descriptor(&descriptor, "ExiVenue")?;
    let market_descriptor = enum_descriptor(&descriptor, "MarketType")?;
    let family_descriptor = enum_descriptor(&descriptor, "EventFamily")?;
    let time_unit_descriptor = enum_descriptor(&descriptor, "TimeUnit")?;
    let parameter_descriptor = message_descriptor(&descriptor, "FeedParameters")?;

    let venues = enum_labels(venue_descriptor, |number| {
        v1::ExiVenue::try_from(number).ok().map(venue_label)
    })?;
    let markets = enum_labels(market_descriptor, |number| {
        v1::MarketType::try_from(number).ok().map(market_label)
    })?;
    let families = family_contracts(family_descriptor)?;
    let query_keys = observed_query_keys()?;
    let parameters = parameter_contracts(parameter_descriptor, &query_keys)?;
    verify_query_order(family_descriptor, parameter_descriptor, &query_keys)?;
    let time_units = time_unit_contracts(time_unit_descriptor, &query_keys)?;

    let base = sample_key(v1::EventFamily::Trade, 0);
    let base_feed_id = format_feed_id(&base)?;
    let path_suffix = format!(
        "{}/{}/{}/{}",
        venue_label(v1::ExiVenue::Binance),
        market_label(v1::MarketType::Spot),
        SAMPLE_SYMBOL,
        family_name(v1::EventFamily::Trade)
    );
    let scheme = base_feed_id
        .strip_suffix(&path_suffix)
        .ok_or("FeedId formatter did not emit the expected identity suffix")?;
    let instrument_id =
        format_instrument_id(v1::ExiVenue::Binance, v1::MarketType::Spot, SAMPLE_SYMBOL);
    let instrument_suffix = format!(
        "{}/{}/{}",
        venue_label(v1::ExiVenue::Binance),
        market_label(v1::MarketType::Spot),
        SAMPLE_SYMBOL
    );
    let instrument_scheme = instrument_id
        .strip_suffix(&instrument_suffix)
        .ok_or("instrument formatter did not emit the expected identity suffix")?;

    let symbol_allowed_ascii = allowed_ascii(|token| {
        format_feed_id(&sample_key_with_symbol(v1::EventFamily::Trade, 0, token)).is_ok()
    });
    let interval_allowed_ascii = allowed_ascii(|token| {
        let mut key = sample_key(v1::EventFamily::Kline, INTERVAL_BIT);
        key.parameters
            .as_mut()
            .expect("sample FeedKey has parameters")
            .interval = Some(token.to_owned());
        format_feed_id(&key).is_ok()
    });
    if format_feed_id(&sample_key_with_symbol(v1::EventFamily::Trade, 0, "É")).is_ok() {
        return Err("FeedId symbol grammar unexpectedly accepts non-ASCII input".into());
    }
    let mut non_ascii_interval = sample_key(v1::EventFamily::Kline, INTERVAL_BIT);
    non_ascii_interval
        .parameters
        .as_mut()
        .expect("sample FeedKey has parameters")
        .interval = Some("é".to_owned());
    if format_feed_id(&non_ascii_interval).is_ok() {
        return Err("FeedId interval grammar unexpectedly accepts non-ASCII input".into());
    }

    Ok(json!({
        "schema_version": 1,
        "generated_by": "exi-contract/examples/feed_identity_contract.rs",
        "contract_version": CONTRACT_VERSION,
        "contract_version_major": CONTRACT_VERSION_MAJOR,
        "contract_version_component_maximum": u32::MAX,
        "descriptor_sha256": DESCRIPTOR_SHA256,
        "scheme": scheme,
        "instrument_scheme": instrument_scheme,
        "symbol_allowed_ascii": symbol_allowed_ascii,
        "interval_allowed_ascii": interval_allowed_ascii,
        "venues": venues,
        "markets": markets,
        "families": families,
        "parameters": parameters,
        "time_unit_nanoseconds": time_units,
        "public_support": public_support_manifest(&venues, &markets)?,
    }))
}

fn public_support_manifest(
    venues: &[Value],
    markets: &[Value],
) -> Result<Vec<Value>, Box<dyn Error>> {
    use exi_contract::public_matrix::{
        inventory_state, PublicFamilyInventoryState, PUBLIC_EVENT_FAMILIES,
    };
    let mut result = Vec::new();
    for venue in venues {
        let venue = v1::ExiVenue::try_from(
            venue["enum_number"].as_i64().ok_or("venue number absent")? as i32,
        )?;
        for market in markets {
            let market = v1::MarketType::try_from(
                market["enum_number"]
                    .as_i64()
                    .ok_or("market number absent")? as i32,
            )?;
            let families = PUBLIC_EVENT_FAMILIES.iter().map(|family| {
                let (state, websocket, rest_supplement) = match inventory_state(venue, market, *family) {
                    PublicFamilyInventoryState::Supported(support) => ("supported", support.websocket, support.rest_supplement),
                    PublicFamilyInventoryState::Missing => ("missing", false, false),
                    PublicFamilyInventoryState::NotApplicable => ("not_applicable", false, false),
                };
                json!({ "family": family_name(*family).to_ascii_uppercase(), "state": state,
                    "websocket": websocket, "rest_supplement": rest_supplement,
                    "metric_intervals": exi_contract::public_metric_interval_variants(venue, market, *family),
                    "native_full": exi_contract::public_native_full_depth(venue, market, *family),
                    "depth_levels": exi_contract::public_depth_level_variants(venue, market, *family) })
            }).collect::<Vec<_>>();
            result.push(json!({ "venue": venue as i32, "market": market as i32, "families": families,
                "native_execution_entries_only": exi_contract::native_execution_entries_only(venue, market),
                "live_kline_intervals": exi_contract::public_kline_interval_variants(venue, market),
                "historical_kline_intervals": exi_contract::supported_historical_kline_intervals(venue, market) }));
        }
    }
    Ok(result)
}

fn enum_descriptor<'a>(
    descriptor: &'a FileDescriptorSet,
    name: &str,
) -> Result<&'a EnumDescriptorProto, Box<dyn Error>> {
    descriptor
        .file
        .iter()
        .filter(|file| file.package.as_deref() == Some("exi.v1"))
        .flat_map(|file| &file.enum_type)
        .find(|candidate| candidate.name.as_deref() == Some(name))
        .ok_or_else(|| format!("descriptor lacks enum {name}").into())
}

fn message_descriptor<'a>(
    descriptor: &'a FileDescriptorSet,
    name: &str,
) -> Result<&'a DescriptorProto, Box<dyn Error>> {
    descriptor
        .file
        .iter()
        .filter(|file| file.package.as_deref() == Some("exi.v1"))
        .flat_map(|file| &file.message_type)
        .find(|candidate| candidate.name.as_deref() == Some(name))
        .ok_or_else(|| format!("descriptor lacks message {name}").into())
}

fn enum_labels<F>(
    descriptor: &EnumDescriptorProto,
    mut label: F,
) -> Result<Vec<Value>, Box<dyn Error>>
where
    F: FnMut(i32) -> Option<&'static str>,
{
    let mut values = descriptor
        .value
        .iter()
        .filter_map(|value| {
            value
                .number
                .filter(|number| *number != 0)
                .map(|number| (number, value))
        })
        .map(|(number, value)| {
            Ok(json!({
                "enum_number": number,
                "enum_name": value.name.as_deref().ok_or("enum value lacks a name")?,
                "label": label(number).ok_or("enum value is unknown to generated Rust")?,
            }))
        })
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    values.sort_by_key(|value| value["enum_number"].as_i64());
    Ok(values)
}

fn family_contracts(descriptor: &EnumDescriptorProto) -> Result<Vec<Value>, Box<dyn Error>> {
    let mut families = Vec::new();
    for descriptor_value in &descriptor.value {
        let number = descriptor_value
            .number
            .ok_or("family enum value lacks a number")?;
        if number == 0 {
            continue;
        }
        let family = v1::EventFamily::try_from(number)?;
        let valid_parameter_masks = (0..=ALL_PARAMETER_BITS)
            .filter(|mask| {
                let key = sample_key(family, *mask);
                key.validate_contract().is_ok() && format_feed_id(&key).is_ok()
            })
            .collect::<Vec<_>>();
        if valid_parameter_masks.is_empty() {
            return Err(format!("family {family:?} has no valid parameter shape").into());
        }
        families.push(json!({
            "enum_number": number,
            "enum_name": descriptor_value.name.as_deref().ok_or("family lacks a name")?,
            "label": family_name(family),
            "valid_parameter_masks": valid_parameter_masks,
        }));
    }
    families.sort_by_key(|value| value["enum_number"].as_i64());
    Ok(families)
}

fn observed_query_keys() -> Result<BTreeMap<String, String>, Box<dyn Error>> {
    let depth = format_feed_id(&sample_key(
        v1::EventFamily::DepthDelta,
        DEPTH_LEVELS_BIT | AGGREGATION_CADENCE_BIT | SNAPSHOT_CADENCE_BIT,
    ))?;
    let interval = format_feed_id(&sample_key(
        v1::EventFamily::Kline,
        INTERVAL_BIT | AGGREGATION_CADENCE_BIT | SNAPSHOT_CADENCE_BIT,
    ))?;
    let mut by_sample = BTreeMap::new();
    let native_full = format_feed_id(&sample_key(v1::EventFamily::DepthDelta, DEPTH_EXTENT_BIT))?;
    for feed_id in [depth, interval, native_full] {
        let (_, query) = feed_id
            .split_once('?')
            .ok_or("parameterized FeedId lacks a query")?;
        for pair in query.split('&') {
            let (key, value) = pair
                .split_once('=')
                .ok_or("FeedId formatter emitted a malformed query pair")?;
            by_sample.insert(value.to_owned(), key.to_owned());
        }
    }
    let expected = [
        (SAMPLE_DEPTH_LEVELS.to_string(), "depth_levels"),
        (SAMPLE_INTERVAL.to_owned(), "interval"),
        (SAMPLE_AGGREGATION_NS.to_string(), "aggregation_cadence"),
        (SAMPLE_SNAPSHOT_NS.to_string(), "snapshot_cadence"),
        ("native_full".to_owned(), "depth_extent"),
    ];
    let mut result = BTreeMap::new();
    for (sample, field) in expected {
        let query_key = by_sample
            .remove(&sample)
            .ok_or_else(|| format!("formatter did not expose query key for {field}"))?;
        result.insert(field.to_owned(), query_key);
    }
    Ok(result)
}

fn parameter_contracts(
    descriptor: &DescriptorProto,
    query_keys: &BTreeMap<String, String>,
) -> Result<Vec<Value>, Box<dyn Error>> {
    let mut fields = descriptor.field.iter().collect::<Vec<_>>();
    fields.sort_by_key(|field| field.number);
    let mut result = Vec::new();
    for field in fields {
        let name = field
            .name
            .as_deref()
            .ok_or("FeedParameters field lacks a name")?;
        let number = field.number.ok_or("FeedParameters field lacks a number")?;
        if !(1..=8).contains(&number) {
            return Err(
                format!("FeedParameters field number {number} cannot form a u8 mask").into(),
            );
        }
        let (kind, maximum) = parameter_kind(field)?;
        result.push(json!({
            "bit": 1_u8 << (number - 1),
            "field": name,
            "query_key": query_keys
                .get(name)
                .ok_or_else(|| format!("no observed query key for {name}"))?,
            "kind": kind,
            "maximum": maximum,
            "values": if name == "depth_extent" { json!(["native_full"]) } else { Value::Null },
            "enum_numbers": if name == "depth_extent" { json!([v1::DepthExtent::NativeFull as i32]) } else { Value::Null },
        }));
    }
    Ok(result)
}

fn verify_query_order(
    families: &EnumDescriptorProto,
    parameters: &DescriptorProto,
    query_keys: &BTreeMap<String, String>,
) -> Result<(), Box<dyn Error>> {
    let mut ordered_parameters = parameters.field.iter().collect::<Vec<_>>();
    ordered_parameters.sort_by_key(|field| field.number);
    for descriptor_value in &families.value {
        let number = descriptor_value
            .number
            .ok_or("family enum value lacks a number")?;
        if number == 0 {
            continue;
        }
        let family = v1::EventFamily::try_from(number)?;
        for mask in 0..=ALL_PARAMETER_BITS {
            let key = sample_key(family, mask);
            if key.validate_contract().is_err() {
                continue;
            }
            let feed_id = format_feed_id(&key)?;
            let actual = match feed_id.split_once('?') {
                None => Vec::new(),
                Some((_, query)) => query
                    .split('&')
                    .map(|pair| pair.split_once('=').map(|(name, _)| name))
                    .collect::<Option<Vec<_>>>()
                    .ok_or("formatter emitted a malformed query")?,
            };
            let expected = ordered_parameters
                .iter()
                .filter(|field| {
                    let number = field.number.expect("parameter field has a number");
                    mask & (1_u8 << (number - 1)) != 0
                })
                .map(|field| {
                    let name = field.name.as_deref().expect("parameter field has a name");
                    query_keys
                        .get(name)
                        .map(String::as_str)
                        .ok_or_else(|| format!("no observed query key for {name}"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            if actual != expected {
                return Err(format!(
                    "FeedId query order drift for {family:?} mask {mask}: expected {expected:?}, got {actual:?}"
                )
                .into());
            }
        }
    }
    Ok(())
}

fn parameter_kind(field: &FieldDescriptorProto) -> Result<(&'static str, Value), Box<dyn Error>> {
    use prost_types::field_descriptor_proto::Type;

    match (
        field.name.as_deref(),
        field.r#type.and_then(|value| Type::try_from(value).ok()),
        field.type_name.as_deref(),
    ) {
        (Some("depth_levels"), Some(Type::Uint32), _) => Ok(("positive_u32", json!(u32::MAX))),
        (Some("interval"), Some(Type::String), _) => Ok(("interval_token", Value::Null)),
        (Some("depth_extent"), Some(Type::Enum), Some(".exi.v1.DepthExtent")) => {
            Ok(("enum_token", Value::Null))
        }
        (
            Some("aggregation_cadence" | "snapshot_cadence"),
            Some(Type::Message),
            Some(".exi.v1.Duration"),
        ) => Ok(("positive_duration", json!(u64::MAX))),
        _ => Err(format!(
            "unsupported FeedParameters field contract: {:?} {:?} {:?}",
            field.name, field.r#type, field.type_name
        )
        .into()),
    }
}

fn time_unit_contracts(
    descriptor: &EnumDescriptorProto,
    query_keys: &BTreeMap<String, String>,
) -> Result<Vec<Value>, Box<dyn Error>> {
    let aggregation_key = query_keys
        .get("aggregation_cadence")
        .ok_or("aggregation cadence query key is absent")?;
    let mut values = Vec::new();
    for descriptor_value in &descriptor.value {
        let number = descriptor_value
            .number
            .ok_or("time-unit enum value lacks a number")?;
        if number == 0 {
            continue;
        }
        let unit = v1::TimeUnit::try_from(number)?;
        let mut key = sample_key(v1::EventFamily::Trade, AGGREGATION_CADENCE_BIT);
        key.parameters
            .as_mut()
            .expect("sample FeedKey has parameters")
            .aggregation_cadence = Some(v1::Duration {
            duration_value: 1,
            unit: unit as i32,
        });
        let feed_id = format_feed_id(&key)?;
        let (_, query) = feed_id
            .split_once('?')
            .ok_or("cadence FeedId lacks a query")?;
        let multiplier = query
            .split('&')
            .find_map(|pair| pair.strip_prefix(&format!("{aggregation_key}=")))
            .ok_or("cadence query key is missing")?
            .parse::<u64>()?;
        values.push(json!({
            "enum_number": number,
            "enum_name": descriptor_value.name.as_deref().ok_or("time unit lacks a name")?,
            "nanoseconds_multiplier": multiplier,
        }));
    }
    values.sort_by_key(|value| value["enum_number"].as_i64());
    Ok(values)
}

fn allowed_ascii<F>(mut accepted: F) -> Vec<u8>
where
    F: FnMut(&str) -> bool,
{
    (0_u8..=127)
        .filter(|byte| {
            let one = [*byte];
            let token = std::str::from_utf8(&one).expect("one ASCII byte is UTF-8");
            accepted(token)
        })
        .collect()
}

fn sample_key(family: v1::EventFamily, mask: u8) -> v1::FeedKey {
    sample_key_with_symbol(family, mask, SAMPLE_SYMBOL)
}

fn sample_key_with_symbol(family: v1::EventFamily, mask: u8, symbol: &str) -> v1::FeedKey {
    v1::FeedKey {
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Binance,
                v1::MarketType::Spot,
                symbol,
            ),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Spot as i32,
            venue_symbol: symbol.to_owned(),
        }),
        family: family as i32,
        parameters: Some(v1::FeedParameters {
            depth_extent: (mask & DEPTH_EXTENT_BIT != 0)
                .then_some(v1::DepthExtent::NativeFull as i32),
            depth_levels: (mask & DEPTH_LEVELS_BIT != 0).then_some(SAMPLE_DEPTH_LEVELS),
            interval: (mask & INTERVAL_BIT != 0).then(|| SAMPLE_INTERVAL.to_owned()),
            aggregation_cadence: (mask & AGGREGATION_CADENCE_BIT != 0).then_some(v1::Duration {
                duration_value: SAMPLE_AGGREGATION_NS,
                unit: v1::TimeUnit::Nanoseconds as i32,
            }),
            snapshot_cadence: (mask & SNAPSHOT_CADENCE_BIT != 0).then_some(v1::Duration {
                duration_value: SAMPLE_SNAPSHOT_NS,
                unit: v1::TimeUnit::Nanoseconds as i32,
            }),
        }),
    }
}
