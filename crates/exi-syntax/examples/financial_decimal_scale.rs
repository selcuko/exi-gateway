//! Print the financial decimal scale that the Python SDK's committed inputs
//! carry.

fn main() {
    println!("{}", exi_syntax::decimal::FINANCIAL_DECIMAL_SCALE);
}
