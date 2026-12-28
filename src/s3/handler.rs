use std::sync::Arc;

use s3s::S3;
use s3s::S3Request;
use s3s::S3Response;
use s3s::S3Result;
use s3s::dto::*;

use crate::access::authorize;
use crate::iam::{Action, Resource};
use crate::state::AppState;

#[derive(Clone)]
pub struct S3Impl {
    state: Arc<AppState>,
}

impl S3Impl {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

#[async_trait::async_trait]
impl S3 for S3Impl {
    async fn create_bucket(
        &self,
        req: S3Request<CreateBucketInput>,
    ) -> S3Result<S3Response<CreateBucketOutput>> {
        authorize(
            &self.state,
            &req,
            Action::CreateBucket,
            Some(&req.input.bucket),
            Resource::Bucket,
        )
        .await?;
        super::ops::bucket::create_bucket(&self.state, req).await
    }

    async fn get_bucket_acl(
        &self,
        req: S3Request<GetBucketAclInput>,
    ) -> S3Result<S3Response<GetBucketAclOutput>> {
        super::ops::bucket::get_bucket_acl(&self.state, req).await
    }

    async fn put_bucket_acl(
        &self,
        req: S3Request<PutBucketAclInput>,
    ) -> S3Result<S3Response<PutBucketAclOutput>> {
        super::ops::bucket::put_bucket_acl(&self.state, req).await
    }

    async fn delete_bucket(
        &self,
        req: S3Request<DeleteBucketInput>,
    ) -> S3Result<S3Response<DeleteBucketOutput>> {
        authorize(
            &self.state,
            &req,
            Action::DeleteBucket,
            Some(&req.input.bucket),
            Resource::Bucket,
        )
        .await?;
        super::ops::bucket::delete_bucket(&self.state, req).await
    }

    async fn head_bucket(
        &self,
        req: S3Request<HeadBucketInput>,
    ) -> S3Result<S3Response<HeadBucketOutput>> {
        super::ops::bucket::head_bucket(&self.state, req).await
    }

    async fn get_bucket_location(
        &self,
        req: S3Request<GetBucketLocationInput>,
    ) -> S3Result<S3Response<GetBucketLocationOutput>> {
        super::ops::bucket::get_bucket_location(&self.state, req).await
    }

    async fn list_buckets(
        &self,
        req: S3Request<ListBucketsInput>,
    ) -> S3Result<S3Response<ListBucketsOutput>> {
        authorize(
            &self.state,
            &req,
            Action::ListBuckets,
            None,
            Resource::Bucket,
        )
        .await?;
        super::ops::bucket::list_buckets(&self.state, req).await
    }

    async fn get_bucket_versioning(
        &self,
        req: S3Request<GetBucketVersioningInput>,
    ) -> S3Result<S3Response<GetBucketVersioningOutput>> {
        super::ops::versioning::get_bucket_versioning(&self.state, req).await
    }

    async fn put_bucket_versioning(
        &self,
        req: S3Request<PutBucketVersioningInput>,
    ) -> S3Result<S3Response<PutBucketVersioningOutput>> {
        super::ops::versioning::put_bucket_versioning(&self.state, req).await
    }

    async fn delete_bucket_lifecycle(
        &self,
        req: S3Request<DeleteBucketLifecycleInput>,
    ) -> S3Result<S3Response<DeleteBucketLifecycleOutput>> {
        authorize(
            &self.state,
            &req,
            Action::DeleteBucketLifecycle,
            Some(&req.input.bucket),
            Resource::Bucket,
        )
        .await?;
        super::ops::lifecycle::delete_bucket_lifecycle(&self.state, req).await
    }

    async fn get_bucket_lifecycle_configuration(
        &self,
        req: S3Request<GetBucketLifecycleConfigurationInput>,
    ) -> S3Result<S3Response<GetBucketLifecycleConfigurationOutput>> {
        authorize(
            &self.state,
            &req,
            Action::GetBucketLifecycleConfiguration,
            Some(&req.input.bucket),
            Resource::Bucket,
        )
        .await?;
        super::ops::lifecycle::get_bucket_lifecycle_configuration(&self.state, req).await
    }

    async fn put_bucket_lifecycle_configuration(
        &self,
        req: S3Request<PutBucketLifecycleConfigurationInput>,
    ) -> S3Result<S3Response<PutBucketLifecycleConfigurationOutput>> {
        authorize(
            &self.state,
            &req,
            Action::PutBucketLifecycleConfiguration,
            Some(&req.input.bucket),
            Resource::Bucket,
        )
        .await?;
        super::ops::lifecycle::put_bucket_lifecycle_configuration(&self.state, req).await
    }

    async fn get_bucket_cors(
        &self,
        req: S3Request<GetBucketCorsInput>,
    ) -> S3Result<S3Response<GetBucketCorsOutput>> {
        authorize(
            &self.state,
            &req,
            Action::GetBucketCors,
            Some(&req.input.bucket),
            Resource::Bucket,
        )
        .await?;
        super::ops::cors::get_bucket_cors(&self.state, req).await
    }

    async fn put_bucket_cors(
        &self,
        req: S3Request<PutBucketCorsInput>,
    ) -> S3Result<S3Response<PutBucketCorsOutput>> {
        authorize(
            &self.state,
            &req,
            Action::PutBucketCors,
            Some(&req.input.bucket),
            Resource::Bucket,
        )
        .await?;
        super::ops::cors::put_bucket_cors(&self.state, req).await
    }

    async fn delete_bucket_cors(
        &self,
        req: S3Request<DeleteBucketCorsInput>,
    ) -> S3Result<S3Response<DeleteBucketCorsOutput>> {
        authorize(
            &self.state,
            &req,
            Action::DeleteBucketCors,
            Some(&req.input.bucket),
            Resource::Bucket,
        )
        .await?;
        super::ops::cors::delete_bucket_cors(&self.state, req).await
    }

    async fn put_object(
        &self,
        req: S3Request<PutObjectInput>,
    ) -> S3Result<S3Response<PutObjectOutput>> {
        super::ops::object::put_object(&self.state, req).await
    }

    async fn get_object(
        &self,
        req: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        super::ops::object::get_object(&self.state, req).await
    }

    async fn get_object_attributes(
        &self,
        req: S3Request<GetObjectAttributesInput>,
    ) -> S3Result<S3Response<GetObjectAttributesOutput>> {
        super::ops::object::attributes::get_object_attributes(&self.state, req).await
    }

    async fn select_object_content(
        &self,
        req: S3Request<SelectObjectContentInput>,
    ) -> S3Result<S3Response<SelectObjectContentOutput>> {
        super::ops::select::select_object_content(&self.state, req).await
    }

    async fn head_object(
        &self,
        req: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        super::ops::object::head_object(&self.state, req).await
    }

    async fn delete_object(
        &self,
        req: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        super::ops::object::delete_object(&self.state, req).await
    }

    async fn delete_objects(
        &self,
        req: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        super::ops::object::delete_objects(&self.state, req).await
    }

    async fn get_object_tagging(
        &self,
        req: S3Request<GetObjectTaggingInput>,
    ) -> S3Result<S3Response<GetObjectTaggingOutput>> {
        super::ops::tagging::get_object_tagging(&self.state, req).await
    }

    async fn put_object_tagging(
        &self,
        req: S3Request<PutObjectTaggingInput>,
    ) -> S3Result<S3Response<PutObjectTaggingOutput>> {
        super::ops::tagging::put_object_tagging(&self.state, req).await
    }

    async fn delete_object_tagging(
        &self,
        req: S3Request<DeleteObjectTaggingInput>,
    ) -> S3Result<S3Response<DeleteObjectTaggingOutput>> {
        super::ops::tagging::delete_object_tagging(&self.state, req).await
    }

    async fn copy_object(
        &self,
        req: S3Request<CopyObjectInput>,
    ) -> S3Result<S3Response<CopyObjectOutput>> {
        super::ops::object::copy_object(&self.state, req).await
    }

    async fn list_objects(
        &self,
        req: S3Request<ListObjectsInput>,
    ) -> S3Result<S3Response<ListObjectsOutput>> {
        authorize(
            &self.state,
            &req,
            Action::ListObjects,
            Some(&req.input.bucket),
            Resource::Prefix(req.input.prefix.as_deref().unwrap_or("")),
        )
        .await?;
        super::ops::object::list_objects(&self.state, req).await
    }

    async fn list_object_versions(
        &self,
        req: S3Request<ListObjectVersionsInput>,
    ) -> S3Result<S3Response<ListObjectVersionsOutput>> {
        super::ops::versioning::list_object_versions(&self.state, req).await
    }

    async fn list_objects_v2(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        super::ops::object::list_objects_v2(&self.state, req).await
    }

    async fn list_multipart_uploads(
        &self,
        req: S3Request<ListMultipartUploadsInput>,
    ) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        super::ops::list_uploads::list_multipart_uploads(&self.state, req).await
    }

    async fn create_multipart_upload(
        &self,
        req: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        super::ops::multipart::create_multipart_upload(&self.state, req).await
    }

    async fn upload_part(
        &self,
        req: S3Request<UploadPartInput>,
    ) -> S3Result<S3Response<UploadPartOutput>> {
        super::ops::multipart::upload_part(&self.state, req).await
    }

    async fn upload_part_copy(
        &self,
        req: S3Request<UploadPartCopyInput>,
    ) -> S3Result<S3Response<UploadPartCopyOutput>> {
        super::ops::object::part_copy::upload_part_copy(&self.state, req).await
    }

    async fn complete_multipart_upload(
        &self,
        req: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        super::ops::multipart::complete_multipart_upload(&self.state, req).await
    }

    async fn abort_multipart_upload(
        &self,
        req: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        authorize(
            &self.state,
            &req,
            Action::AbortMultipartUpload,
            Some(&req.input.bucket),
            Resource::Object(&req.input.key),
        )
        .await?;
        super::ops::multipart::abort_multipart_upload(&self.state, req).await
    }

    async fn list_parts(
        &self,
        req: S3Request<ListPartsInput>,
    ) -> S3Result<S3Response<ListPartsOutput>> {
        authorize(
            &self.state,
            &req,
            Action::ListParts,
            Some(&req.input.bucket),
            Resource::Object(&req.input.key),
        )
        .await?;
        super::ops::multipart::list_parts(&self.state, req).await
    }
}
