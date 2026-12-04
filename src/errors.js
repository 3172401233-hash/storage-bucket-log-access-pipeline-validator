export class AclDeniedError extends Error {
  constructor(bucketName) {
    super(`ACL 拒绝写入目标 bucket: ${bucketName}`);
    this.name = "AclDeniedError";
    this.code = "ACL_DENIED";
    this.bucketName = bucketName;
  }
}

export class UploadFailureError extends Error {
  constructor(bucketName, cause) {
    super(`上传到 bucket ${bucketName} 失败: ${cause}`);
    this.name = "UploadFailureError";
    this.code = "UPLOAD_FAILED";
    this.bucketName = bucketName;
    this.cause = cause;
  }
}
