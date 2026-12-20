//! The language a venue's historical reader speaks to the core.
//!
//! The interval a page is asked in and its boundary arithmetic, the request
//! one page is, the kline every decoder builds, the raw-value reads, the
//! query helper, and the error a reader reports.

use exi_contract::{v1, ContractValidationError, ValidateContract};
use serde::Deserialize;
use serde_json::value::RawValue;
use thiserror::Error;
use time::format_description::well_known::Rfc3339;
use time::{Date, Month, OffsetDateTime};
use url::Url;

use crate::clock::timestamp_scalar;
use crate::kline_interval::KlineIntervalBoundary;
use crate::venue::{parse_venue_decimal, VenueDecimalError};

/// What a venue's reader can report about a request it cannot build or a
/// response it cannot read. The core folds it into its own error.
#[derive(Debug, Error)]
pub enum HistoricalVenueError {
    #[error("invalid historical-kline contract: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("historical-kline response is malformed: {0}")]
    MalformedResponse(&'static str),
    #[error("historical-kline upstream reports failure code {code}: {message}")]
    UpstreamFailure { code: i64, message: String },
    #[error("historical-kline response decimal is invalid: {0}")]
    Decimal(#[from] VenueDecimalError),
    #[error("historical-kline request timestamp is outside the venue query range")]
    TimestampOutOfRange,
    #[error("historical-kline interval arithmetic overflowed")]
    IntervalOverflow,
    #[error("historical-kline interval is unsupported for this venue and market")]
    UnsupportedInterval,
    #[error("{0}")]
    NativeInstrument(String),
    #[error("the venue catalog for this market has not been read yet")]
    CatalogNotRead,
    #[error("{0}")]
    CatalogUnavailable(String),
    #[error("historical-kline window opens before the oldest candle the venue serves: {detail}")]
    OutsideVenueRetention {
        oldest_retained_time: Option<v1::Timestamp>,
        detail: &'static str,
    },
}

/// One page of closed candles the core asks a venue for. A request builder
/// reads all of it; a decoder reads the instrument, market, interval and
/// cursor.
pub struct KlinePageRequest<'a> {
    pub instrument: &'a v1::InstrumentIdentity,
    pub market: v1::MarketType,
    pub interval: HistoricalInterval,
    pub cursor_ms: i64,
    pub end_inclusive_ms: i64,
    pub page_end_exclusive_ms: i64,
    pub page_size: u32,
    pub wire_page_size: u32,
}

impl<'a> KlinePageRequest<'a> {
    /// The one-candle page of the span still open at the venue's `now_ms`.
    pub fn open_span(
        instrument: &'a v1::InstrumentIdentity,
        market: v1::MarketType,
        interval: HistoricalInterval,
        now_ms: i64,
    ) -> Result<Self, HistoricalVenueError> {
        let cursor_ms = interval.floor_open_ms(now_ms)?;
        let page_end_exclusive_ms = interval.advance_open_ms(cursor_ms, 1)?;
        Ok(Self {
            instrument,
            market,
            interval,
            cursor_ms,
            end_inclusive_ms: page_end_exclusive_ms - 1,
            page_end_exclusive_ms,
            page_size: 1,
            wire_page_size: 1,
        })
    }

    /// The caller's page size, capped at the opens between the cursor and the
    /// page end: the most candles the window can hold.
    pub fn window_page_size(&self) -> Result<u32, HistoricalVenueError> {
        let mut opens = 0;
        let mut open_ms = self.cursor_ms;
        while opens < self.page_size && open_ms < self.page_end_exclusive_ms {
            opens += 1;
            open_ms = self.interval.advance_open_ms(open_ms, 1)?;
        }
        Ok(opens)
    }
}

/// The venue's candle for the span opening at `open_ms`, marked forming: the
/// span was still open at the venue time the page was planned from. `None`
/// when the answer states no candle for that span. A page row is a closed
/// candle by its contract, so the forming candle leaves it as a payload.
pub fn open_span_kline(
    klines: Vec<v1::HistoricalKline>,
    open_ms: i64,
) -> Result<Option<v1::KlinePayload>, HistoricalVenueError> {
    for kline in klines {
        let Some(open_time) = kline.open_time.as_ref() else {
            continue;
        };
        if contract_timestamp_ceil_ms(open_time)? != open_ms {
            continue;
        }
        let Some(mut candle) = kline.value else {
            continue;
        };
        candle.is_final = Some(false);
        return Ok(Some(candle));
    }
    Ok(None)
}

/// One page of settled funding rates the core asks a venue for, over the
/// half-open window `[start_ms, end_exclusive_ms)`.
pub struct FundingRatePageRequest<'a> {
    pub instrument: &'a v1::InstrumentIdentity,
    pub start_ms: i64,
    pub end_exclusive_ms: i64,
    /// Local wall time when this read starts, for venue retention checks.
    pub observed_at_ms: i64,
    pub page_size: u32,
    pub boundary_rows: &'a [v1::HistoricalFundingRateIdentity],
}

/// The rates one venue answer holds, oldest first, and the part of the window
/// it left unread.
pub struct FundingRatePage {
    pub rates: Vec<v1::HistoricalFundingRate>,
    pub remaining: Option<FundingRateRemaining>,
}

pub struct FundingRateRemaining {
    pub start_ms: i64,
    pub end_exclusive_ms: i64,
    pub boundary_rows: Vec<v1::HistoricalFundingRateIdentity>,
}

impl FundingRatePageRequest<'_> {
    pub fn wire_page_size(&self, cap: u32) -> u32 {
        time_page_size(self.page_size, self.boundary_rows.len(), cap)
    }
}

pub(crate) fn time_page_size(page_size: u32, boundary_count: usize, cap: u32) -> u32 {
    page_size
        .saturating_add(u32::try_from(boundary_count).unwrap_or(u32::MAX))
        .min(cap)
}

/// Retains an inclusive boundary and removes identities already delivered there.
/// Rows arrive ordered by time; identities include their source time.
pub(crate) fn finish_time_page<T, I: Clone + PartialEq, E>(
    rows: &mut Vec<T>,
    previous: &[I],
    full: bool,
    newest_first: bool,
    identity: impl Fn(&T) -> I,
    time: impl Fn(&I) -> Option<i64>,
    cannot_advance: E,
) -> Result<Option<(i64, Vec<I>)>, E> {
    let boundary = if newest_first {
        rows.first()
    } else {
        rows.last()
    }
    .map(&identity)
    .and_then(|row| time(&row));
    let mut boundary_rows: Vec<_> = rows
        .iter()
        .map(&identity)
        .filter(|row| time(row) == boundary)
        .collect();
    for row in previous {
        if time(row) == boundary && !boundary_rows.contains(row) {
            boundary_rows.push(row.clone());
        }
    }
    rows.retain(|row| !previous.contains(&identity(row)));
    if full && rows.is_empty() {
        return Err(cannot_advance);
    }
    Ok(if full {
        boundary.map(|time| (time, boundary_rows))
    } else {
        None
    })
}

/// Keeps the boundary instant until every stated row identity there has been
/// delivered. The venue decides page direction; this owns no funding cadence.
pub fn finish_funding_page(
    mut rates: Vec<v1::HistoricalFundingRate>,
    request: &FundingRatePageRequest<'_>,
    newest_first: bool,
    cap: u32,
) -> Result<FundingRatePage, FundingHistoryVenueError> {
    let limit = request.wire_page_size(cap);
    if rates.len() > cap as usize {
        return Err(FundingHistoryVenueError::MalformedResponse(
            "funding history exceeded its limit",
        ));
    }
    let full = rates.len() >= limit as usize;
    rates.sort_by(|a, b| {
        a.funding_time
            .as_ref()
            .map(|t| t.epoch_value)
            .cmp(&b.funding_time.as_ref().map(|t| t.epoch_value))
            .then_with(|| a.rate_type.cmp(&b.rate_type))
    });
    let mut previous = None;
    for row in &rates {
        row.validate_contract()?;
        let time = row
            .funding_time
            .as_ref()
            .expect("validated funding row has time")
            .epoch_value;
        let identity = (time, row.rate_type.as_deref());
        if !(request.start_ms..request.end_exclusive_ms).contains(&time)
            || previous == Some(identity)
        {
            return Err(FundingHistoryVenueError::MalformedResponse(
                "funding history window or row identity disagrees",
            ));
        }
        previous = Some(identity);
    }
    // Some venues have a fixed response cap and no limit parameter. Keep the
    // caller's page bounded without skipping the unread part of that answer.
    if newest_first && rates.len() > limit as usize {
        rates.drain(..rates.len() - limit as usize);
    } else {
        rates.truncate(limit as usize);
    }
    let remaining = finish_time_page(
        &mut rates,
        request.boundary_rows,
        full,
        newest_first,
        |row| v1::HistoricalFundingRateIdentity {
            funding_time: row.funding_time,
            rate_type: row.rate_type.clone(),
        },
        |row| row.funding_time.as_ref().map(|t| t.epoch_value),
        FundingHistoryVenueError::MalformedResponse(
            "funding history cannot advance within the venue page limit",
        ),
    )?
    .map(|(time, boundary_rows)| FundingRateRemaining {
        start_ms: if newest_first { request.start_ms } else { time },
        end_exclusive_ms: if newest_first {
            time + 1
        } else {
            request.end_exclusive_ms
        },
        boundary_rows,
    });
    Ok(FundingRatePage { rates, remaining })
}

#[derive(Debug, Error)]
pub enum FundingHistoryVenueError {
    #[error("{0}")]
    NativeInstrument(String),
    #[error("the venue catalog for this market has not been read yet")]
    CatalogNotRead,
    #[error("funding-history window is outside venue retention: {detail}")]
    OutsideVenueRetention {
        oldest_retained_time: Option<v1::Timestamp>,
        detail: &'static str,
    },
    #[error("funding-history response is malformed: {0}")]
    MalformedResponse(&'static str),
    #[error("funding-history upstream reports failure code {code}: {message}")]
    UpstreamFailure { code: i64, message: String },
    #[error("funding-history response decimal is invalid: {0}")]
    Decimal(#[from] VenueDecimalError),
    #[error("invalid funding-history contract: {0}")]
    Contract(#[from] ContractValidationError),
}

/// A venue that serves closed mark-price candles and settled funding rates.
pub trait MarkPriceHistoryVenue: Send + Sync {
    fn page_cap(&self) -> u32;
    /// A price-specific source can own tokens and calendar boundaries that
    /// differ from trade candles. Other readers use the venue's trade interval.
    fn interval(&self, _token: &str) -> Option<Result<HistoricalInterval, HistoricalVenueError>> {
        None
    }
    fn mark_price_kline_request(
        &self,
        url: &mut Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError>;
    fn decode_mark_price_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError>;
}

/// A venue that serves its actual funding settlement list.
pub trait FundingHistoryVenue: Send + Sync {
    /// A numbered native list may need another read before it reaches the
    /// requested end. The source boundary must move towards older settlements.
    fn funding_rate_next_request(
        &self,
        _url: &Url,
        _body: &[u8],
        _request: &FundingRatePageRequest<'_>,
    ) -> Result<Option<(Url, i64)>, FundingHistoryVenueError> {
        Ok(None)
    }
    fn funding_rate_request(
        &self,
        url: &mut Url,
        request: &FundingRatePageRequest<'_>,
    ) -> Result<(), FundingHistoryVenueError>;
    fn decode_funding_rates(
        &self,
        body: &[u8],
        request: &FundingRatePageRequest<'_>,
    ) -> Result<FundingRatePage, FundingHistoryVenueError>;
}

/// One closed mark-price candle whose venue states no close time.
pub fn build_mark_price_kline(
    open_ms: i64,
    interval: HistoricalInterval,
    open: &RawValue,
    high: &RawValue,
    low: &RawValue,
    close: &RawValue,
) -> Result<v1::HistoricalMarkPriceKline, HistoricalVenueError> {
    let close_ms = interval
        .advance_open_ms(open_ms, 1)?
        .checked_sub(1)
        .ok_or(HistoricalVenueError::IntervalOverflow)?;
    let kline = v1::HistoricalMarkPriceKline {
        open_time: Some(source_timestamp_ms(open_ms)),
        close_time: Some(derived_timestamp_ms(close_ms)),
        open: Some(raw_decimal(open)?),
        high: Some(raw_decimal(high)?),
        low: Some(raw_decimal(low)?),
        close: Some(raw_decimal(close)?),
    };
    kline.validate_contract()?;
    Ok(kline)
}

/// The column layout of a venue whose kline rows are JSON arrays.
#[derive(Debug, Clone, Copy)]
pub struct ArrayKlineLayout {
    pub required_columns: usize,
    pub close_column: ArrayKlineCloseColumn,
    pub trade_count_column: Option<usize>,
}

/// The column holding a venue's close time, and which instant it names.
#[derive(Debug, Clone, Copy)]
pub enum ArrayKlineCloseColumn {
    /// The candle's last millisecond.
    LastMillisecond(usize),
    /// Keep a canonical close; derive the interval boundary for an irregular one.
    IntervalBoundary(usize),
    /// The instant the next candle opens.
    NextOpen(usize),
}

/// What a venue's row says about a candle's close.
#[derive(Debug, Clone, Copy)]
pub enum KlineClose {
    /// The venue states the candle's last millisecond.
    LastMillisecond(i64),
    /// The venue states the instant the next candle opens.
    NextOpen(i64),
    /// The venue states no close time.
    Unstated,
}

pub fn decode_array_klines(
    body: &[u8],
    interval: HistoricalInterval,
    layout: ArrayKlineLayout,
) -> Result<Vec<v1::HistoricalKline>, HistoricalVenueError> {
    let rows: Vec<Vec<&RawValue>> = serde_json::from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid kline array JSON"))?;
    rows.into_iter()
        .map(|row| {
            if row.len() < layout.required_columns {
                return Err(HistoricalVenueError::MalformedResponse(
                    "kline array row is too short",
                ));
            }
            let trade_count = layout
                .trade_count_column
                .map(|column| raw_u32(row[column]))
                .transpose()?;
            let open_ms = raw_i64(row[0])?;
            let close = match layout.close_column {
                ArrayKlineCloseColumn::LastMillisecond(column) => {
                    KlineClose::LastMillisecond(raw_i64(row[column])?)
                }
                ArrayKlineCloseColumn::IntervalBoundary(column) => {
                    let close_ms = raw_i64(row[column])?;
                    let next_open_ms = interval.advance_open_ms(open_ms, 1)?;
                    if close_ms.checked_add(1) == Some(next_open_ms) {
                        KlineClose::LastMillisecond(close_ms)
                    } else {
                        KlineClose::NextOpen(next_open_ms)
                    }
                }
                ArrayKlineCloseColumn::NextOpen(column) => {
                    KlineClose::NextOpen(raw_i64(row[column])?)
                }
            };
            build_kline(
                open_ms,
                close,
                interval,
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
                Some(row[7]),
                trade_count,
            )
        })
        .collect()
}

pub const NANOS_PER_MILLISECOND: i128 = 1_000_000;
const DAY_MS: i64 = 86_400_000;
const WEEK_MS: i64 = 7 * DAY_MS;

/// The weekday on which one venue's native calendar week opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CalendarWeekAnchor {
    Monday,
    Thursday,
}

impl CalendarWeekAnchor {
    const fn epoch_offset_ms(self) -> i64 {
        match self {
            // 1970-01-01 was Thursday; the following Monday was four days later.
            Self::Monday => 4 * DAY_MS,
            Self::Thursday => 0,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct HistoricalInterval {
    pub canonical: &'static str,
    pub boundary: KlineIntervalBoundary,
    pub calendar_week_anchor: Option<CalendarWeekAnchor>,
    pub wire: &'static str,
}

impl HistoricalInterval {
    pub fn fixed_duration_ms(self) -> Option<i64> {
        match self.boundary {
            KlineIntervalBoundary::Fixed { duration_ms } => Some(duration_ms),
            KlineIntervalBoundary::Calendar { .. } => None,
        }
    }

    pub fn floor_open_ms(self, timestamp_ms: i64) -> Result<i64, HistoricalVenueError> {
        match self.boundary {
            KlineIntervalBoundary::Calendar {
                unit: "week",
                count,
            } => floor_calendar_week_open_ms(
                self.calendar_week_anchor
                    .ok_or(HistoricalVenueError::UnsupportedInterval)?,
                count,
                timestamp_ms,
            ),
            _ => floor_interval_open_ms(self.boundary, timestamp_ms),
        }
    }

    pub fn align_open_ms(self, timestamp_ms: i64) -> Result<i64, HistoricalVenueError> {
        let floor = self.floor_open_ms(timestamp_ms)?;
        if floor == timestamp_ms {
            Ok(floor)
        } else {
            self.advance_open_ms(floor, 1)
        }
    }

    pub fn advance_open_ms(self, open_ms: i64, steps: usize) -> Result<i64, HistoricalVenueError> {
        match self.boundary {
            KlineIntervalBoundary::Calendar {
                unit: "week",
                count,
            } => advance_calendar_week_open_ms(count, open_ms, steps),
            _ => advance_interval_open_ms(self.boundary, open_ms, steps),
        }
    }

    pub fn page_end_exclusive_ms(
        self,
        cursor_ms: i64,
        request_end_ms: i64,
        page_size: usize,
    ) -> Result<i64, HistoricalVenueError> {
        Ok(request_end_ms.min(self.advance_open_ms(cursor_ms, page_size)?))
    }
}

fn floor_calendar_week_open_ms(
    anchor: CalendarWeekAnchor,
    count: u32,
    timestamp_ms: i64,
) -> Result<i64, HistoricalVenueError> {
    let span_ms = WEEK_MS
        .checked_mul(i64::from(count))
        .ok_or(HistoricalVenueError::IntervalOverflow)?;
    let offset_ms = anchor.epoch_offset_ms();
    timestamp_ms
        .checked_sub(offset_ms)
        .and_then(|shifted| shifted.div_euclid(span_ms).checked_mul(span_ms))
        .and_then(|floored| floored.checked_add(offset_ms))
        .ok_or(HistoricalVenueError::IntervalOverflow)
}

fn advance_calendar_week_open_ms(
    count: u32,
    open_ms: i64,
    steps: usize,
) -> Result<i64, HistoricalVenueError> {
    WEEK_MS
        .checked_mul(i64::from(count))
        .and_then(|span| span.checked_mul(i64::try_from(steps).ok()?))
        .and_then(|span| open_ms.checked_add(span))
        .ok_or(HistoricalVenueError::IntervalOverflow)
}

pub fn floor_interval_open_ms(
    boundary: KlineIntervalBoundary,
    timestamp_ms: i64,
) -> Result<i64, HistoricalVenueError> {
    match boundary {
        KlineIntervalBoundary::Fixed { duration_ms } => {
            Ok(timestamp_ms.div_euclid(duration_ms) * duration_ms)
        }
        KlineIntervalBoundary::Calendar { unit: "month", .. } => {
            calendar_month_start_ms(timestamp_ms)
        }
        KlineIntervalBoundary::Calendar { .. } => Err(HistoricalVenueError::UnsupportedInterval),
    }
}

pub fn advance_interval_open_ms(
    boundary: KlineIntervalBoundary,
    open_ms: i64,
    steps: usize,
) -> Result<i64, HistoricalVenueError> {
    match boundary {
        KlineIntervalBoundary::Fixed { duration_ms } => duration_ms
            .checked_mul(i64::try_from(steps).map_err(|_| HistoricalVenueError::IntervalOverflow)?)
            .and_then(|span| open_ms.checked_add(span))
            .ok_or(HistoricalVenueError::IntervalOverflow),
        KlineIntervalBoundary::Calendar {
            unit: "month",
            count,
        } => add_calendar_months_ms(open_ms, count, steps),
        KlineIntervalBoundary::Calendar { .. } => Err(HistoricalVenueError::UnsupportedInterval),
    }
}

fn calendar_month_start_ms(timestamp_ms: i64) -> Result<i64, HistoricalVenueError> {
    let timestamp_ns = i128::from(timestamp_ms)
        .checked_mul(NANOS_PER_MILLISECOND)
        .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
    let datetime = OffsetDateTime::from_unix_timestamp_nanos(timestamp_ns)
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)?;
    let date = Date::from_calendar_date(datetime.year(), datetime.month(), 1)
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)?;
    i64::try_from(date.midnight().assume_utc().unix_timestamp_nanos() / NANOS_PER_MILLISECOND)
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)
}

fn add_calendar_months_ms(
    open_ms: i64,
    count: u32,
    steps: usize,
) -> Result<i64, HistoricalVenueError> {
    let timestamp_ns = i128::from(open_ms)
        .checked_mul(NANOS_PER_MILLISECOND)
        .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
    let datetime = OffsetDateTime::from_unix_timestamp_nanos(timestamp_ns)
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)?;
    let month_zero = i64::from(u8::from(datetime.month())) - 1;
    let step_months = i64::from(count)
        .checked_mul(i64::try_from(steps).map_err(|_| HistoricalVenueError::IntervalOverflow)?)
        .ok_or(HistoricalVenueError::IntervalOverflow)?;
    let absolute_month = i64::from(datetime.year())
        .checked_mul(12)
        .and_then(|value| value.checked_add(month_zero))
        .and_then(|value| value.checked_add(step_months))
        .ok_or(HistoricalVenueError::IntervalOverflow)?;
    let year = i32::try_from(absolute_month.div_euclid(12))
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)?;
    let month = Month::try_from(
        u8::try_from(absolute_month.rem_euclid(12) + 1)
            .map_err(|_| HistoricalVenueError::TimestampOutOfRange)?,
    )
    .map_err(|_| HistoricalVenueError::TimestampOutOfRange)?;
    let date = Date::from_calendar_date(year, month, 1)
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)?;
    i64::try_from(date.midnight().assume_utc().unix_timestamp_nanos() / NANOS_PER_MILLISECOND)
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)
}

pub fn contract_timestamp_ceil_ms(timestamp: &v1::Timestamp) -> Result<i64, HistoricalVenueError> {
    let nanos = timestamp_scalar(timestamp);
    if nanos < 0 {
        return Err(HistoricalVenueError::TimestampOutOfRange);
    }
    let millis = nanos.div_euclid(NANOS_PER_MILLISECOND)
        + i128::from(nanos.rem_euclid(NANOS_PER_MILLISECOND) != 0);
    i64::try_from(millis).map_err(|_| HistoricalVenueError::TimestampOutOfRange)
}

pub fn set_query(url: &mut Url, pairs: &[(&str, String)]) {
    url.query_pairs_mut().clear().extend_pairs(pairs.iter());
}

#[derive(Debug, Deserialize)]
pub struct MillisecondServerTime {
    #[serde(rename = "serverTime")]
    pub server_time_ms: i64,
}

pub fn rfc3339_epoch_ms(
    value: &str,
    invalid_message: &'static str,
) -> Result<i64, HistoricalVenueError> {
    let parsed = OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_| HistoricalVenueError::MalformedResponse(invalid_message))?;
    i64::try_from(parsed.unix_timestamp_nanos().div_euclid(1_000_000))
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)
}

#[allow(clippy::too_many_arguments)]
pub fn build_kline(
    open_ms: i64,
    close_time: KlineClose,
    interval: HistoricalInterval,
    open: &RawValue,
    high: &RawValue,
    low: &RawValue,
    close: &RawValue,
    volume: &RawValue,
    quote_volume: Option<&RawValue>,
    trade_count: Option<u32>,
) -> Result<v1::HistoricalKline, HistoricalVenueError> {
    build_kline_values(
        open_ms,
        close_time,
        interval,
        raw_decimal(open)?,
        raw_decimal(high)?,
        raw_decimal(low)?,
        raw_decimal(close)?,
        raw_decimal(volume)?,
        quote_volume.map(raw_decimal).transpose()?,
        trade_count,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_kline_values(
    open_ms: i64,
    close_time: KlineClose,
    interval: HistoricalInterval,
    open: v1::ExactDecimal,
    high: v1::ExactDecimal,
    low: v1::ExactDecimal,
    close: v1::ExactDecimal,
    volume: v1::ExactDecimal,
    quote_volume: Option<v1::ExactDecimal>,
    trade_count: Option<u32>,
) -> Result<v1::HistoricalKline, HistoricalVenueError> {
    // The contract's close time is the candle's last millisecond; anything
    // else is derived from the next open.
    let close_time = match close_time {
        KlineClose::LastMillisecond(close_ms) => source_timestamp_ms(close_ms),
        KlineClose::NextOpen(next_open_ms) => derived_timestamp_ms(
            next_open_ms
                .checked_sub(1)
                .ok_or(HistoricalVenueError::IntervalOverflow)?,
        ),
        KlineClose::Unstated => derived_timestamp_ms(
            interval
                .advance_open_ms(open_ms, 1)?
                .checked_sub(1)
                .ok_or(HistoricalVenueError::IntervalOverflow)?,
        ),
    };
    let kline = v1::HistoricalKline {
        open_time: Some(source_timestamp_ms(open_ms)),
        close_time: Some(close_time),
        value: Some(v1::KlinePayload {
            interval: interval.canonical.to_owned(),
            open: Some(open),
            high: Some(high),
            low: Some(low),
            close: Some(close),
            volume: Some(volume),
            quote_volume,
            trade_count,
            is_final: Some(true),
            open_time: Some(source_timestamp_ms(open_ms)),
            close_time: Some(close_time),
        }),
    };
    kline.validate_contract()?;
    Ok(kline)
}

pub fn raw_decimal(value: &RawValue) -> Result<v1::ExactDecimal, HistoricalVenueError> {
    parse_venue_decimal(value.get().as_bytes()).map_err(Into::into)
}

/// Round a JSON financial token at ingress using the shared financial scale.
pub fn raw_financial_decimal(value: &RawValue) -> Result<v1::ExactDecimal, VenueDecimalError> {
    let text = value.get();
    let token = text
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
        .unwrap_or(text);
    let token = exi_syntax::decimal::lex_financial_decimal_token(token.as_bytes())
        .map_err(exi_contract::ExactDecimalWireError::from)?;
    let decimal = exi_contract::encode_exact_decimal(token)?;
    decimal.validate_contract()?;
    Ok(decimal)
}

pub fn raw_i64(value: &RawValue) -> Result<i64, HistoricalVenueError> {
    serde_json::from_str::<i64>(value.get())
        .or_else(|_| {
            serde_json::from_str::<String>(value.get())
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| serde_json::Error::io(std::io::Error::other("invalid integer")))
        })
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid kline timestamp"))
}

pub fn raw_u32(value: &RawValue) -> Result<u32, HistoricalVenueError> {
    serde_json::from_str::<u64>(value.get())
        .ok()
        .and_then(|value| u32::try_from(value).ok())
        .ok_or(HistoricalVenueError::MalformedResponse(
            "invalid kline trade count",
        ))
}

pub fn source_timestamp_ms(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    }
}

pub fn derived_timestamp_ms(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Derived as i32,
    }
}
