const MAX_CLIENT_ID_BYTES: usize = 128;
pub const NEUTRAL_CLIENT_ID: &str = "unattributed";

pub fn normalize_client_id(client_id: &str) -> &str {
    if client_id.is_empty()
        || client_id.len() > MAX_CLIENT_ID_BYTES
        || client_id.trim() != client_id
        || !client_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':'))
    {
        return NEUTRAL_CLIENT_ID;
    }
    client_id
}
