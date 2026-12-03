use crate::pinning::{config::SecretToken, psa::PsaClient};

pub const FILEBASE_BASE_URL: &str = "https://api.filebase.io/v1/ipfs";

pub fn build_filebase(name: String, token: SecretToken, endpoint: Option<String>) -> PsaClient {
    PsaClient::new(
        name,
        endpoint.unwrap_or_else(|| FILEBASE_BASE_URL.to_owned()),
        token,
    )
}
