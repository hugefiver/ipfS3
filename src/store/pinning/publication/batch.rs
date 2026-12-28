use super::*;
use crate::store::import::ownership::admit_content_mutations_in_transaction;
use std::collections::BTreeMap;

/// Only admit the destination after the DAG is hot. A failed write condition
/// must roll back supersession of any existing writer along with publication.
pub(crate) async fn publish(
    db: &DatabaseConnection,
    request: PublicationRequest,
    receipt: Option<crate::kubo::LocalResidencyVerificationReceipt>,
    captured: DecidedPublish<'_>,
    incarnation: &str,
    overwrite: bool,
) -> AppResult<PublicationResult> {
    validate_request(&request)?;
    captured.validate(&request)?;
    let snapshot = captured.snapshot(&request.policy)?;
    let decision = super::super::decision::serialize(&snapshot.decision)?;
    let receipt = receipt
        .map(|r| HotPublicationReceipt::validate(r, &request.object.cid))
        .transpose()?;
    let condition = (!overwrite).then_some(conditions::WriteCondition::NoneMatch(
        s3s::dto::ETagCondition::Any,
    ));
    retry_publication(|| {
        let request = request.clone();
        let decision = decision.clone();
        let limits = snapshot.limits.clone();
        let receipt = receipt.clone();
        let condition = condition.clone();
        let incarnation = incarnation.to_owned();
        let mutation_id = snapshot.decision.origin.request_id.clone();
        db.transaction(move |txn| {
            Box::pin(async move {
                let object = &request.object;
                lock_bucket_for_ownership(txn, &object.bucket).await?;
                let state = crate::store::bucket::lock_plain_publication_state(
                    txn,
                    &object.bucket,
                    &incarnation,
                    &object.key,
                )
                .await?;
                let guards = admit_content_mutations_in_transaction(
                    txn,
                    &object.bucket,
                    &BTreeSet::from([object.key.clone()]),
                    &BTreeMap::from([(object.key.clone(), mutation_id)]),
                    None,
                    crate::import::SupersedeReason::CopyObject,
                    Utc::now(),
                )
                .await?;
                let (result, now) = publish_locked_object(
                    txn,
                    &request,
                    state,
                    receipt.as_ref(),
                    &limits,
                    Some(decision),
                    condition.as_ref(),
                )
                .await?;
                complete_standard_mutation_in_transaction(txn, &guards[0], now).await?;
                Ok(result)
            })
        })
    })
    .await
}
