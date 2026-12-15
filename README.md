# Delete an S3 bucket

Requires Go 1.24 or later and AWS credentials. Run these commands from this folder. Replace the example bucket name and Region with your own.

Preview the bucket. This reads up to one object entry and one multipart upload to check whether any exist.

```powershell
go run . -bucket my-bucket -region ap-south-1
```

Stop any apps, uploads, or replication jobs that can write to the bucket. The next command permanently deletes its contents and then the bucket.

```powershell
go run . -bucket my-bucket -region ap-south-1 -confirm my-bucket
```

- Use `-profile` if your AWS credentials are in a named profile.
- Use `-owner` with the bucket owner's 12-digit AWS account ID to have S3 verify the target account.
- The tool lists pages while up to 8 workers delete batches of up to 1,000 entries each. Set `-workers 16` to raise the concurrency limit. The supported range is 1–64.
- If the run is interrupted or an AWS error stops it, rerun the same command after addressing the error. It lists the remaining entries again.

## Live progress

The terminal clears and redraws once a second. The display shows the bucket name, deleted objects or versions, data deleted, speed, busy workers, retries and failures. Redirected output uses plain lines.

The counts cover the current run. The byte total sums the sizes S3 listed for successful deletions. Each version counts individually. Delete markers and aborted uploads have their own counts and contribute zero bytes to the data total. The final display includes the exact byte count.

If S3 reports partial success, the tool counts the successful entries immediately and retries only transient failures up to twice. On a permanent failure it stops scheduling work, lets outstanding requests finish, and prints the failed keys with version IDs where available, AWS error codes and messages. It leaves the bucket in place. Request outcomes that S3 could not confirm are excluded from the deletion totals.

The tool works with general-purpose buckets. It deletes objects, all versions and delete markers where versioning has been enabled, and incomplete multipart uploads. S3 can block deletion when MFA Delete, Object Lock, or bucket access point dependencies apply. [AWS bucket deletion documentation](https://docs.aws.amazon.com/AmazonS3/latest/userguide/delete-bucket.html) · [AWS object deletion documentation](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html)

## IAM permissions

Grant access to the specific bucket and its objects.

| Operation | IAM actions |
| --- | --- |
| Read the versioning status | `s3:GetBucketVersioning` |
| List objects in a never-versioned bucket | `s3:ListBucket` |
| List versions and delete markers when versioning is enabled or suspended | `s3:ListBucketVersions` |
| List incomplete uploads | `s3:ListBucketMultipartUploads` |
| Abort incomplete uploads | `s3:AbortMultipartUpload` |
| Delete objects and versions | `s3:DeleteObject`, plus `s3:DeleteObjectVersion` for versioned entries |
| Delete the empty bucket | `s3:DeleteBucket` |


TO GET AWS CREDENTIALS JUST INSTALL AWS CLI AND RUN `aws login` FIRST.
