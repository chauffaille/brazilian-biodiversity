#!/bin/sh
# One-shot MinIO init: bronze bucket + least-privilege ETL user (idempotent).
set -eu

echo "Waiting for MinIO at http://minio:9000 ..."
i=0
until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  i=$((i + 1)); [ "$i" -ge 30 ] && { echo "MinIO not reachable"; exit 1; }
  sleep 2
done

mc mb --ignore-existing "local/${MINIO_BRONZE_BUCKET}"

cat > /tmp/bronze-rw.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
     "Resource": ["arn:aws:s3:::${MINIO_BRONZE_BUCKET}"]},
    {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
     "Resource": ["arn:aws:s3:::${MINIO_BRONZE_BUCKET}/*"]}
  ]
}
EOF
mc admin policy create local bronze-readwrite /tmp/bronze-rw.json 2>/dev/null \
  || echo "policy bronze-readwrite already exists"
mc admin user add local "$MINIO_ETL_ACCESS_KEY" "$MINIO_ETL_SECRET_KEY"
mc admin policy attach local bronze-readwrite --user "$MINIO_ETL_ACCESS_KEY" 2>/dev/null \
  || echo "policy already attached"

mc ls local
echo "MinIO init done."
