# datastore-s3-proxy

Serves one DE user's Data Store files to that user's Substrate agents over the
S3 API. Agents can't use FUSE, the iRODS CSI driver or the native iRODS
protocol, but they can make HTTP(S) requests, so each user gets a proxy that
speaks S3 on the front and iRODS (through go-irodsclient) on the back.

## How a request is authorized

1. The agent's S3 client signs its request with placeholder keys.
2. Substrate's egress gateway matches the agent's egress rule for the proxy's
   host and replaces the `Authorization` header with `Bearer <actor JWT>`.
3. The proxy verifies the JWT against Substrate's JWKS (ES256, issuer,
   audience, expiry). It requires the `actor/<atespace>/<name>` subject and
   the `actor.ate.dev` claim to agree, and the atespace to be the one this
   proxy serves. The SigV4 signature itself is ignored.
4. The actor's buckets come from the bucket map. Each bucket is rooted at a
   collection or, for a single-file input, a data object.
5. The proxy connects to iRODS as a rodsadmin proxy user acting as the DE
   user, so iRODS ACLs apply to every request.

A request that doesn't come through the gateway has no actor token and gets
`403 AccessDenied`.

## Supported S3 operations

| Operation                   | Notes                                                                         |
| --------------------------- | ----------------------------------------------------------------------------- |
| ListBuckets                 | The calling actor's buckets                                                   |
| HeadBucket                  | Sets `x-amz-bucket-region`                                                    |
| GetBucketLocation           |                                                                               |
| ListObjects, ListObjectsV2  | Prefix, any delimiter, paging, `encoding-type=url`                            |
| GetObject                   | Single and multiple ranges, conditional headers                               |
| HeadObject                  |                                                                               |
| PutObject                   | `aws-chunked` bodies, trailing checksums, `Content-MD5`                       |
| CopyObject                  | Server-side iRODS copy, also between the actor's buckets                      |
| DeleteObject                | Data objects go to the iRODS trash                                            |
| DeleteObjects               | Up to 1,000 keys, per-key results                                             |
| Multipart upload            | Create, UploadPart, Complete and Abort; parts may arrive in any order         |

Anything else, including creating or deleting buckets, versioning, tagging,
ACLs, `select` and listing uploads or parts, returns `501 NotImplemented`.
Presigned URLs don't work, because signatures aren't accepted as
authentication.

Keys ending in `/` name folders: a zero-length PUT creates the collection,
and HEAD, GET and DELETE act on it. Keys with empty, `.` or `..` segments are
rejected, so a key can't leave its bucket.

## Behaviour worth knowing

- **Checksums.** Uploads are checked against every checksum the client sends:
  `Content-MD5`, a hex `x-amz-content-sha256`, and `x-amz-checksum-*` (CRC32,
  CRC32C, CRC64NVME, SHA-1, SHA-256) as headers or `aws-chunked` trailers. A
  mismatch returns `BadDigest` and removes the partial object.
- **ETags** are the object's MD5, as in S3. Reads and listings use the MD5
  iRODS records within about half a minute of each write; uploads return the
  MD5 the proxy computes while streaming, which is the same value. An object
  with no MD5 recorded yet gets a stand-in from its path, size and
  modification time, suffixed `-1` so clients that compare ETags with their
  own MD5 skip the check. Multipart uploads return S3's `<md5 of part md5s>-<parts>` form from
  Complete; later reads return the whole object's MD5.
- **Multipart uploads** write each part straight to its offset in one data
  object, `STAGING_ROOT/<upload ID>/assembled`, through iRODS replica tokens.
  The first part that arrives with a declared length sets the part size, and
  later parts no larger than that go to `(n-1) × part size`. Parts that can't
  (no declared length, larger than the part size, or arriving after the
  upload's writer was closed) are staged as their own data objects. On
  Complete a uniform layout needs only its staged parts copied in, so it
  finishes in about a second; anything else is joined from byte ranges, which
  copies every byte a second time. Complete returns `200` straight away and
  sends whitespace every 10 seconds until the result is ready, as S3 does.
  - Each upload writing in place holds an iRODS connection until Complete,
    Abort or `IN_PLACE_IDLE_TIMEOUT` without parts. At most
    `MAX_IN_PLACE_UPLOADS` do at once; the rest stage every part.
  - The record of what went where is kept in memory, so it assumes one proxy
    process per user. After a restart, uploads that wrote in place return
    `NoSuchUpload` and the client must start again; uploads that only staged
    parts carry on.
  - Uploads idle for longer than `UPLOAD_EXPIRY` are removed.
- **Backpressure.** At most `MAX_IRODS_CONNECTIONS` iRODS operations run at
  once; open reads and writes count. A request that can't get a connection
  within `IRODS_CONNECTION_WAIT` gets `503 SlowDown`, which S3 clients retry.
  So does a write to an object iRODS reports as locked.
- **No caching.** Every request goes to iRODS, so changes made elsewhere and
  ACL changes show up immediately.
- **The bucket map** is reloaded when its file changes, as a mounted ConfigMap
  does. If a reload fails the proxy refuses requests rather than keep stale
  grants.

## Configuration

Each setting is a flag that defaults to the environment variable named in
parentheses. The iRODS password is read from `IRODS_PROXY_PASSWORD`, falling
back to `-irods-proxy-password`, so it needn't appear in process listings.

| Variable                 | Default                                   | Meaning
| ------------------------ | ----------------------------------------- | -------------------------------------------------------------------------------------------------
| `LISTEN_ADDR`            | `:8080`                                   | Address to serve on
| `TLS_CERT_FILE`          |                                           | Serve HTTPS with this certificate; plain HTTP when unset
| `TLS_KEY_FILE`           |                                           | Key for `TLS_CERT_FILE`
| `IRODS_HOST`             | required                                  | iRODS host
| `IRODS_PORT`             | `1247`                                    | iRODS port
| `IRODS_ZONE`             | required                                  | iRODS zone
| `IRODS_PROXY_USER`       | required                                  | rodsadmin user the proxy authenticates as
| `IRODS_PROXY_PASSWORD`   | required                                  | Its password
| `IRODS_DEFAULT_RESOURCE` |                                           | Resource for new data objects
| `DE_USER`                | required                                  | DE user the proxy acts for
| `MAX_IRODS_CONNECTIONS`  | `8`                                       | Cap on concurrent iRODS operations; at least 2
| `IRODS_CONNECTION_WAIT`  | `5s`                                      | Wait for a free connection before `503 SlowDown`
| `JWT_ISSUER`             | required                                  | Actor JWT issuer, e.g. `https://idp.ate-system.svc`
| `JWT_AUDIENCE`           | required                                  | Audience the egress rule requests for the proxy
| `JWKS_URL`               | `<issuer>/openid/v1/jwks`                 | Where to fetch signing keys
| `JWKS_CA_FILE`           | system roots                              | CA bundle for the JWKS endpoint
| `JWKS_SERVER_NAME`       |                                           | TLS server name override, for reaching JWKS via a tunnel
| `JWKS_TIMEOUT`           | `10s`                                     | Timeout for fetching the JWKS
| `ATESPACE`               | required                                  | The only atespace whose actors may use this proxy
| `BUCKET_MAP_FILE`        | required                                  | Bucket map, described below
| `REGION`                 | `us-east-1`                               | Region reported to clients
| `STAGING_ROOT`           | `/<zone>/home/<user>/.datastore-s3-proxy` | Collection for in-progress multipart uploads
| `MAX_IN_PLACE_UPLOADS`   | half of `MAX_IRODS_CONNECTIONS`           | Uploads writing parts in place at once; `0` stages all parts; at most `MAX_IRODS_CONNECTIONS` − 2
| `IN_PLACE_IDLE_TIMEOUT`  | `30m`                                     | Time without parts before an upload stops writing in place
| `UPLOAD_EXPIRY`          | `168h`                                    | Age at which abandoned multipart uploads are removed
| `SWEEP_INTERVAL`         | `1h`                                      | How often to look for abandoned uploads

The bucket map is JSON, keyed by actor name and then bucket name. Bucket names
are 3–63 lowercase letters, digits and hyphens; paths are absolute.

```json
{
  "a-6f1c2e7d": {
    "reads": "/iplant/home/someone/reads",
    "output": "/iplant/home/someone/analyses/run-1"
  }
}
```

The health check is `GET /-/healthz`. It can't collide with a bucket because
`-` isn't a valid bucket name.

## Client setup

Clients need only environment variables:

```sh
export AWS_ENDPOINT_URL=https://<proxy host>   # AWS SDKs and CLI
export S3_ENDPOINT_URL=https://<proxy host>    # s5cmd
export AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID=placeholder AWS_SECRET_ACCESS_KEY=placeholder
```

## Development

```sh
go test -race ./...
golangci-lint run ./...
```

The S3 handler tests drive the server with the AWS SDK for Go v2 over TLS
against an in-memory store, including streaming uploads with trailing
checksums and concurrent multipart uploads.
