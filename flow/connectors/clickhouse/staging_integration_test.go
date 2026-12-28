//go:build tilt

package connclickhouse

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/iterator"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func listStagedKeys(t *testing.T, store StagingStore, prefix string) []string {
	t.Helper()
	var keys []string
	switch store := store.(type) {
	case *s3StagingStore:
		client, err := utils.CreateS3Client(t.Context(), store.creds)
		require.NoError(t, err)
		pages := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
			Bucket: aws.String(store.bucket),
			Prefix: aws.String(prefix),
		})
		for pages.HasMorePages() {
			page, err := pages.NextPage(t.Context())
			require.NoError(t, err)
			for _, object := range page.Contents {
				keys = append(keys, aws.ToString(object.Key))
			}
		}
	case *gcsStagingStore:
		it := store.client.Bucket(store.bucket).Objects(t.Context(), &storage.Query{Prefix: prefix})
		for {
			attrs, err := it.Next()
			if errors.Is(err, iterator.Done) {
				break
			}
			require.NoError(t, err)
			keys = append(keys, attrs.Name)
		}
	default:
		t.Fatalf("unexpected staging store %T", store)
	}
	return keys
}

func newTestStagingStore(t *testing.T, provider string, bucket string) StagingStore {
	t.Helper()
	env := map[string]string{
		"PEERDB_CLICKHOUSE_STAGING_PROVIDER":    provider,
		"PEERDB_CLICKHOUSE_STAGING_BUCKET_NAME": bucket,
	}
	var config protos.ClickhouseConfig
	if provider == "s3" {
		// without an endpoint, the test would run against a bucket in AWS
		endpoint := os.Getenv("AWS_ENDPOINT_URL_S3")
		require.NotEmpty(t, endpoint, "AWS_ENDPOINT_URL_S3 must be set")
		config.Endpoint = &endpoint
		config.AccessKeyId = os.Getenv("AWS_ACCESS_KEY_ID")
		config.SecretAccessKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
		config.Region = os.Getenv("AWS_REGION")
	}
	t.Setenv("PEERDB_DEPLOYMENT_UID", "test_staging_delete_prefix")
	ctx := context.WithValue(t.Context(), shared.FlowNameKey, strings.ToLower(common.RandomString(16)))
	store, err := createStagingStore(ctx, env, &config, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.DeletePrefix(context.WithoutCancel(ctx), store.KeyPrefix()))
	})
	return store
}

type stagedObjects struct {
	store    StagingStore
	prefix   string
	otherKey string // outside of prefix
}

func setupStagedObjects(t *testing.T, provider string, bucket string, numObjects int) stagedObjects {
	t.Helper()
	store := newTestStagingStore(t, provider, bucket)
	upload := func(ctx context.Context, key string) error {
		return store.Upload(ctx, nil, key, strings.NewReader("test"))
	}
	if s3Store, ok := store.(*s3StagingStore); ok {
		// Upload opens a new connection on every call
		client, err := utils.CreateS3Client(t.Context(), s3Store.creds)
		require.NoError(t, err)
		upload = func(ctx context.Context, key string) error {
			_, err := client.PutObject(ctx, &s3.PutObjectInput{
				Bucket: aws.String(s3Store.bucket), Key: aws.String(key), Body: strings.NewReader("test"),
			})
			return err
		}
	}

	staged := stagedObjects{
		store:    store,
		prefix:   store.KeyPrefix() + "/deleted",
		otherKey: store.KeyPrefix() + "/other/0.avro",
	}
	require.NoError(t, upload(t.Context(), staged.otherKey))
	group, ctx := errgroup.WithContext(t.Context())
	group.SetLimit(32)
	for i := range numObjects {
		group.Go(func() error {
			return upload(ctx, fmt.Sprintf("%s/%d.avro", staged.prefix, i))
		})
	}
	require.NoError(t, group.Wait())
	return staged
}

func TestStagingStoreDeletePrefix(t *testing.T) {
	for _, tt := range []struct {
		provider   string
		bucket     string
		numObjects int
	}{
		{provider: "s3", bucket: "peerdb", numObjects: 1001},                   // listed in two pages
		{provider: "gcs", bucket: "peerdb_ci_staging_bucket", numObjects: 100}, // more than stagingDeleteParallelism
	} {
		t.Run(tt.provider+" overlapping cleanups", func(t *testing.T) {
			staged := setupStagedObjects(t, tt.provider, tt.bucket, tt.numObjects)
			var group errgroup.Group
			for range 2 {
				group.Go(func() error { return staged.store.DeletePrefix(t.Context(), staged.prefix) })
			}
			require.NoError(t, group.Wait())
			require.Equal(t, []string{staged.otherKey}, listStagedKeys(t, staged.store, staged.store.KeyPrefix()))
		})

		t.Run(tt.provider+" cancelled cleanup", func(t *testing.T) {
			staged := setupStagedObjects(t, tt.provider, tt.bucket, tt.numObjects)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- staged.store.DeletePrefix(ctx, staged.prefix) }()
			// 0.avro is listed first, once it's gone deletes are in progress
			for len(done) == 0 && len(listStagedKeys(t, staged.store, staged.prefix+"/0.avro")) > 0 {
			}
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
			require.NotEmpty(t, listStagedKeys(t, staged.store, staged.prefix))

			require.NoError(t, staged.store.DeletePrefix(t.Context(), staged.prefix))
			require.Equal(t, []string{staged.otherKey}, listStagedKeys(t, staged.store, staged.store.KeyPrefix()))
		})
	}
}
