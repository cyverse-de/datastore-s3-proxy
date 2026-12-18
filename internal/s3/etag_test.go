package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func md5ETag(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func headETag(t *testing.T, f *fixture, bucket, key string) string {
	t.Helper()
	out, err := f.client.HeadObject(context.Background(), &awss3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	return aws.ToString(out.ETag)
}

func TestETagsUseMD5(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	if got, want := headETag(t, f, "reads", "a.txt"), md5ETag([]byte("hello, world")); got != want {
		t.Errorf("existing object ETag = %s, want %s", got, want)
	}
	page, err := f.client.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{Bucket: aws.String("reads"), Prefix: aws.String("a.txt")})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := aws.ToString(page.Contents[0].ETag), md5ETag([]byte("hello, world")); got != want {
		t.Errorf("listed ETag = %s, want %s", got, want)
	}

	data := []byte("fresh upload")
	put, err := f.client.PutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String("output"), Key: aws.String("new.txt"), Body: bytes.NewReader(data)})
	if err != nil {
		t.Fatal(err)
	}
	if got := aws.ToString(put.ETag); got != md5ETag(data) {
		t.Errorf("PutObject ETag = %s, want %s", got, md5ETag(data))
	}
	if got := headETag(t, f, "output", "new.txt"); !strings.HasSuffix(got, `-1"`) {
		t.Errorf("ETag before iRODS records a checksum = %s, want the -1 stand-in", got)
	}
	f.mem.ComputeChecksums()
	if got := headETag(t, f, "output", "new.txt"); got != md5ETag(data) {
		t.Errorf("ETag after iRODS records a checksum = %s, want %s", got, md5ETag(data))
	}

	cp, err := f.client.CopyObject(ctx, &awss3.CopyObjectInput{Bucket: aws.String("output"), Key: aws.String("copy.txt"), CopySource: aws.String("reads/a.txt")})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := aws.ToString(cp.CopyObjectResult.ETag), md5ETag([]byte("hello, world")); got != want {
		t.Errorf("CopyObject ETag = %s, want %s", got, want)
	}
}

func TestMultipartETags(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	key := aws.String("mp.bin")
	create, err := f.client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{Bucket: aws.String("output"), Key: key})
	if err != nil {
		t.Fatal(err)
	}

	var completed []types.CompletedPart
	var md5s []byte
	for n := int32(1); n <= 3; n++ {
		data := bytes.Repeat([]byte{byte('a' + n)}, 1000)
		out, err := f.client.UploadPart(ctx, &awss3.UploadPartInput{
			Bucket: aws.String("output"), Key: key, UploadId: create.UploadId, PartNumber: aws.Int32(n), Body: bytes.NewReader(data),
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := aws.ToString(out.ETag); got != md5ETag(data) {
			t.Errorf("part %d ETag = %s, want %s", n, got, md5ETag(data))
		}
		sum := md5.Sum(data)
		md5s = append(md5s, sum[:]...)
		completed = append(completed, types.CompletedPart{PartNumber: aws.Int32(n), ETag: out.ETag})
	}

	// Once iRODS has the parts' checksums, a wrong part ETag is caught.
	f.mem.ComputeChecksums()
	wrong := append([]types.CompletedPart{}, completed...)
	wrong[1] = types.CompletedPart{PartNumber: aws.Int32(2), ETag: aws.String(md5ETag([]byte("other")))}
	_, err = f.client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
		Bucket: aws.String("output"), Key: key, UploadId: create.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: wrong},
	})
	if code := errorCode(err); code != "InvalidPart" {
		t.Errorf("Complete with a wrong part ETag: code %q (%v), want InvalidPart", code, err)
	}

	out, err := f.client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
		Bucket: aws.String("output"), Key: key, UploadId: create.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf(`"%x-3"`, md5.Sum(md5s))
	if got := aws.ToString(out.ETag); got != want {
		t.Errorf("Complete ETag = %s, want %s", got, want)
	}
}
