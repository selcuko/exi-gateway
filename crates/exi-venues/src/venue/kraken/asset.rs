use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("unsupported Kraken asset code {0}")]
pub(super) struct KrakenAssetCodeError(pub String);

pub(super) fn canonical_asset(value: &str) -> Result<String, KrakenAssetCodeError> {
    let uppercase = value.to_ascii_uppercase();
    let canonical = match uppercase.as_str() {
        "XXBT" | "XBT" => "BTC",
        "XXDG" | "XDG" => "DOGE",
        "XETC" => "ETC",
        "XETH" => "ETH",
        "XLTC" => "LTC",
        "XMLN" => "MLN",
        "XREP" => "REP",
        "XXLM" => "XLM",
        "XXMR" => "XMR",
        "XXRP" => "XRP",
        "XZEC" => "ZEC",
        "ZARS" => "ARS",
        "ZAUD" => "AUD",
        "ZCAD" => "CAD",
        "ZCLP" => "CLP",
        "ZCOP" => "COP",
        "ZDKK" => "DKK",
        "ZEUR" => "EUR",
        "ZGBP" => "GBP",
        "ZGEL" => "GEL",
        "ZGHS" => "GHS",
        "ZJPY" => "JPY",
        "ZLKR" => "LKR",
        "ZMXN" => "MXN",
        "ZPLN" => "PLN",
        "ZSEK" => "SEK",
        "ZUGX" => "UGX",
        "ZUSD" => "USD",
        "ZVND" => "VND",
        "ZXOF" => "XOF",
        "KFEE" => "FEE",
        _ => uppercase.as_str(),
    };
    if canonical.is_empty()
        || !canonical
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return Err(KrakenAssetCodeError(value.to_owned()));
    }
    Ok(canonical.to_owned())
}
