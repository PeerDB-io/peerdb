package connclickhouse

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/googleapis/gax-go/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
)

// S3 Tests:

func newFakeS3Store(server *httptest.Server, bucket, prefix string) *s3StagingStore {
	return &s3StagingStore{
		creds: utils.NewStaticAWSCredentialsProvider(utils.AWSCredentials{
			EndpointUrl: aws.String(server.URL),
			AWS:         aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"},
		}, "us-east-1", nil, ""),
		bucket: bucket,
		prefix: prefix,
	}
}

func TestS3StagingStoreValidate_HappyPath(t *testing.T) {
	var puts, deletes atomic.Int32
	var putPath, deletePath atomic.Value

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			puts.Add(1)
			putPath.Store(r.URL.Path)
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			deletes.Add(1)
			deletePath.Store(r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected method %s on %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer server.Close()

	err := newFakeS3Store(server, "my-bucket", "stage/1").Validate(t.Context())
	require.NoError(t, err)
	require.Equal(t, int32(1), puts.Load(), "expected exactly one PUT")
	require.Equal(t, int32(1), deletes.Load(), "expected exactly one DELETE")

	put, _ := putPath.Load().(string)
	del, _ := deletePath.Load().(string)
	require.Equal(t, put, del, "PUT and DELETE must target the same key")
	require.True(t,
		strings.HasPrefix(put, "/my-bucket/stage/1/"+stagingCheckObjectPrefix),
		"unexpected key path %q", put,
	)
}

func TestS3StagingStoreValidate_PutFailure(t *testing.T) {
	var puts, deletes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			puts.Add(1)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		deletes.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	err := newFakeS3Store(server, "b", "p").Validate(t.Context())
	require.ErrorContains(t, err, "failed to write to bucket")
	require.Positive(t, puts.Load(), "PUT must have been attempted")
	require.Equal(t, int32(0), deletes.Load(), "DELETE must not run when PUT fails")
}

func TestS3StagingStoreValidate_DeleteFailure(t *testing.T) {
	var deletes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			deletes.Add(1)
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer server.Close()

	err := newFakeS3Store(server, "b", "p").Validate(t.Context())
	require.ErrorContains(t, err, "failed to delete from bucket")
	require.Positive(t, deletes.Load(), "DELETE must have been attempted")
}

func TestS3StagingStoreValidate_EmptyPrefix(t *testing.T) {
	var seenPath atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath.Store(r.URL.Path)
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()

	require.NoError(t, newFakeS3Store(server, "bkt", "").Validate(t.Context()))

	path, _ := seenPath.Load().(string)
	require.True(t, strings.HasPrefix(path, "/bkt/"+stagingCheckObjectPrefix), "got %q", path)
	require.NotContains(t, path, "//"+stagingCheckObjectPrefix, "must not produce double slash")
}

func TestStagingStoreClickHouseAccessMethod(t *testing.T) {
	tests := []struct {
		name   string
		store  StagingStore
		method string
	}{
		{name: "S3 uses direct S3 reads", store: &s3StagingStore{}, method: "S3"},
		{name: "GCS uses signed URL reads", store: &gcsStagingStore{}, method: "URL"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.method, tt.store.ClickHouseAccessMethod())
		})
	}
}

// GCS tests:

func newFakeGCSStore(t *testing.T, server *httptest.Server, bucket, prefix string) *gcsStagingStore {
	t.Helper()
	// STORAGE_EMULATOR_HOST disables auth in the storage SDK and routes the
	// JSON API to the test server.
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(server.URL, "http://"))

	client, err := storage.NewClient(t.Context(),
		option.WithoutAuthentication(),
		option.WithEndpoint(server.URL),
		option.WithHTTPClient(server.Client()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	return &gcsStagingStore{client: client, bucket: bucket, prefix: prefix}
}

func TestGCSStagingStoreValidate_HappyPath(t *testing.T) {
	var uploads, deletes atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Logf("GCS request: %s %s", r.Method, r.URL.Path)
		switch {
		case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/b/my-bucket/o"):
			uploads.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"name":"obj","bucket":"my-bucket"}`))

		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/b/my-bucket/o/"):
			deletes.Add(1)
			w.WriteHeader(http.StatusNoContent)

		default:
			t.Errorf("unexpected GCS request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer server.Close()

	err := newFakeGCSStore(t, server, "my-bucket", "stage/1").Validate(t.Context())
	require.NoError(t, err)
	require.Equal(t, int32(1), uploads.Load(), "expected exactly one upload")
	require.Equal(t, int32(1), deletes.Load(), "expected exactly one delete")
}

func TestGCSStagingStoreValidate_UploadFailure(t *testing.T) {
	var deletes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/b/"):
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":403,"message":"forbidden"}}`))
		case r.Method == http.MethodDelete:
			deletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected GCS request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer server.Close()

	err := newFakeGCSStore(t, server, "b", "p").Validate(t.Context())
	require.ErrorContains(t, err, "failed to finalize test object in GCS")
	require.Equal(t, int32(0), deletes.Load(), "DELETE must not run when upload fails")
}

func TestGCSStagingStoreValidate_DeleteFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/b/"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"name":"obj","bucket":"b"}`))
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":403,"message":"forbidden"}}`))
		default:
			t.Errorf("unexpected GCS request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer server.Close()

	err := newFakeGCSStore(t, server, "b", "p").Validate(t.Context())
	require.ErrorContains(t, err, "failed to delete test object from GCS")
}

func TestGCSStagingStoreDeletePrefix_Throttling(t *testing.T) {
	for _, tt := range []struct {
		name             string
		throttled        int32
		expectedAttempts int32
		expectedErr      bool
	}{
		{name: "brief throttling is retried", throttled: 1, expectedAttempts: 2},
		{
			name: "sustained throttling fails", throttled: gcsDeleteMaxAttempts,
			expectedAttempts: gcsDeleteMaxAttempts, expectedErr: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method != http.MethodDelete:
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"items":[{"name":"stage/flow/a"}]}`))
				case attempts.Add(1) <= tt.throttled:
					w.WriteHeader(http.StatusTooManyRequests)
				default:
					w.WriteHeader(http.StatusNoContent)
				}
			}))
			defer server.Close()
			store := newFakeGCSStore(t, server, "b", "stage")
			store.client.SetRetry(storage.WithBackoff(gax.Backoff{Initial: time.Millisecond, Max: time.Millisecond}))

			err := store.DeletePrefix(t.Context(), "stage/flow")
			require.Equal(t, tt.expectedAttempts, attempts.Load())
			if !tt.expectedErr {
				require.NoError(t, err)
				return
			}
			apiErr, ok := errors.AsType[*googleapi.Error](err)
			require.True(t, ok, "expected googleapi.Error, got %v", err)
			require.Equal(t, http.StatusTooManyRequests, apiErr.Code)
		})
	}
}
