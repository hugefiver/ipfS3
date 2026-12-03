use crate::pinning::provider::{
    PinningProvider, ProviderError, RemotePin, RemotePinStatus, SubmitPin,
};

pub struct NoopProvider {
    name: String,
}

impl NoopProvider {
    pub fn new(name: String) -> Self {
        Self { name }
    }
}

impl Default for NoopProvider {
    fn default() -> Self {
        Self::new("noop".to_owned())
    }
}

#[async_trait::async_trait]
impl PinningProvider for NoopProvider {
    fn name(&self) -> &str {
        &self.name
    }

    async fn submit(&self, request: SubmitPin) -> Result<RemotePin, ProviderError> {
        Ok(RemotePin {
            request_id: format!("noop:{}", request.cid),
            cid: request.cid,
            status: RemotePinStatus::Pinned,
            raw_status: "pinned".to_owned(),
            failure_reason: None,
        })
    }

    async fn unpin(&self, _request_id: &str) -> Result<(), ProviderError> {
        Ok(())
    }
}
