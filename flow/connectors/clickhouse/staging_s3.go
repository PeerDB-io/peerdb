package connclickhouse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"time"

	clickhouseproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	peerdb_clickhouse "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

// s3StagingStore implements StagingStore for AWS S3 (and S3-compatible services).
type s3StagingStore struct {
	creds    utils.AWSCredentialsProvider
	bucket   string
	prefix   string
	fullPath string // original "s3://bucket/prefix" for logging
}

//nolint:iface // factory function intentionally returns interface
func newS3StagingStore(
	ctx context.Context,
	config *protos.ClickhouseConfig,
	unifiedBucketName string,
	chVersion *clickhouseproto.Version, // nil when the server version is unknown, skips version checks
) (StagingStore, error) {
	var awsConfig utils.PeerAWSCredentials
	var awsBucketPath string
	if config.S3 != nil {
		awsConfig = utils.NewPeerAWSCredentials(config.S3)
		awsBucketPath = config.S3.Url
	} else {
		awsConfig = utils.PeerAWSCredentials{
			Credentials: aws.Credentials{
				AccessKeyID:     config.AccessKeyId,
				SecretAccessKey: config.SecretAccessKey,
			},
			EndpointUrl: config.Endpoint,
			Region:      config.Region,
		}
		awsBucketPath = config.S3Path
	}

	credentialsProvider, err := utils.GetAWSCredentialsProvider(ctx, "clickhouse", awsConfig)
	if err != nil {
		return nil, err
	}

	if awsBucketPath == "" {
		if unifiedBucketName == "" {
			return nil, errors.New("PeerDB ClickHouse Bucket Name not set")
		}
		deploymentUID := internal.PeerDBDeploymentUID()
		flowName, _ := ctx.Value(shared.FlowNameKey).(string)
		bucketPathSuffix := fmt.Sprintf("%s/%s", url.PathEscape(deploymentUID), url.PathEscape(flowName))
		awsBucketPath = fmt.Sprintf("s3://%s/%s", unifiedBucketName, bucketPathSuffix)
	}

	// S3 with session tokens requires ClickHouse >= 24.3.1
	// https://github.com/ClickHouse/ClickHouse/issues/61230
	credentials, err := credentialsProvider.Retrieve(ctx)
	if err != nil {
		return nil, err
	}
	if credentials.AWS.SessionToken != "" && chVersion != nil {
		if !clickhouseproto.CheckMinVersion(
			clickhouseproto.Version{Major: 24, Minor: 3, Patch: 1},
			*chVersion,
		) {
			return nil, fmt.Errorf(
				"provide S3 Transient Stage details explicitly or upgrade to ClickHouse version >= 24.3.1, current version is %s. %s",
				*chVersion,
				"You can also contact PeerDB support for implicit S3 stage setup for older versions of ClickHouse.")
		}
	}

	s3o, err := utils.NewS3BucketAndPrefix(awsBucketPath)
	if err != nil {
		return nil, fmt.Errorf("failed to parse S3 bucket path: %w", err)
	}

	return &s3StagingStore{
		bucket:   s3o.Bucket,
		prefix:   s3o.Prefix,
		fullPath: awsBucketPath,
		creds:    credentialsProvider,
	}, nil
}

func (s *s3StagingStore) Upload(ctx context.Context, env map[string]string, key string, body io.Reader) error {
	logger := internal.LoggerFromCtx(ctx)

	s3svc, err := utils.CreateS3Client(ctx, s.creds)
	if err != nil {
		return fmt.Errorf("failed to create S3 client: %w", err)
	}

	partSize, err := internal.PeerDBS3PartSize(ctx, env)
	if err != nil {
		return fmt.Errorf("could not get s3 part size config: %w", err)
	}

	uploader := transfermanager.New(s3svc, utils.S3TransferOptions(partSize))

	if _, err := uploader.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Body:   body,
	}); err != nil {
		// transfermanager loses the context.Canceled unwrap chain when AbortMultipartUpload also
		// fails on the canceled upload context; rejoin the cause so classifier sees the cancellation
		// https://github.com/aws/aws-sdk-go-v2/blob/feature/s3/transfermanager/v0.3.10/feature/s3/transfermanager/api_op_UploadObject.go#L1204
		if ctxErr := context.Cause(ctx); ctxErr != nil {
			err = errors.Join(err, ctxErr)
		}
		s3Path := "s3://" + s.bucket + "/" + key
		logger.Error("failed to upload file", slog.Any("error", err), slog.String("s3_path", s3Path))
		return exceptions.NewS3Error(fmt.Errorf("failed to upload file to S3: %w", err))
	}

	logger.Info("finished S3 upload", slog.String("key", key))
	return nil
}

func (s *s3StagingStore) TableFunctionExpr(ctx context.Context, key string, format string) (string, error) {
	endpoint := s.creds.GetEndpointURL()
	region := s.creds.GetRegion()
	fileURL := utils.FileURLForS3Service(endpoint, region, s.bucket, key)

	creds, err := s.creds.Retrieve(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to retrieve S3 credentials: %w", err)
	}
	if creds.AWS.CanExpire {
		logger := internal.LoggerFromCtx(ctx)
		logger.Info("Retrieved temporary AWS credentials for table function",
			slog.Time("expiryTimestamp", creds.AWS.Expires),
			slog.Duration("duration", time.Until(creds.AWS.Expires)))
	}

	var expr strings.Builder
	expr.WriteString("s3(")
	expr.WriteString(peerdb_clickhouse.QuoteLiteral(fileURL))
	expr.WriteByte(',')
	expr.WriteString(peerdb_clickhouse.QuoteLiteral(creds.AWS.AccessKeyID))
	expr.WriteByte(',')
	expr.WriteString(peerdb_clickhouse.QuoteLiteral(creds.AWS.SecretAccessKey))
	if creds.AWS.SessionToken != "" {
		expr.WriteByte(',')
		expr.WriteString(peerdb_clickhouse.QuoteLiteral(creds.AWS.SessionToken))
	}
	expr.WriteString(",")
	expr.WriteString(peerdb_clickhouse.QuoteLiteral(format))
	expr.WriteByte(')')
	return expr.String(), nil
}

func (s *s3StagingStore) DeletePrefix(ctx context.Context, prefix string) error {
	logger := internal.LoggerFromCtx(ctx)

	s3svc, err := utils.CreateS3Client(ctx, s.creds)
	if err != nil {
		return fmt.Errorf("failed to create S3 client: %w", err)
	}

	logger.Info("Deleting objects from S3",
		slog.String("bucket", s.bucket), slog.String("prefix", prefix))

	startTime := time.Now()
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(stagingDeleteParallelism)
	var numObjects int
	pages := s3.NewListObjectsV2Paginator(s3svc, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(prefix),
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			listErr := exceptions.NewS3Error(fmt.Errorf("failed to list objects from bucket: %w", err))
			return errors.Join(listErr, group.Wait())
		}

		for _, object := range page.Contents {
			numObjects++
			group.Go(func() error {
				if _, err := s3svc.DeleteObject(groupCtx, &s3.DeleteObjectInput{
					Bucket: aws.String(s.bucket),
					Key:    object.Key,
				}); err != nil {
					return exceptions.NewS3Error(fmt.Errorf("failed to delete object %s from bucket: %w", aws.ToString(object.Key), err))
				}
				return nil
			})
		}
	}
	if err := group.Wait(); err != nil {
		return err
	}

	logger.Info("Deleted objects from S3",
		slog.String("bucket", s.bucket), slog.String("prefix", prefix),
		slog.Int("objects", numObjects), slog.Duration("duration", time.Since(startTime)))
	return nil
}

func (s *s3StagingStore) Validate(ctx context.Context) error {
	s3Client, err := utils.CreateS3Client(ctx, s.creds)
	if err != nil {
		return fmt.Errorf("failed to create S3 client: %w", err)
	}

	key := strings.TrimPrefix(s.prefix+"/"+stagingCheckObjectPrefix+uuid.NewString(), "/")
	body := strings.NewReader(time.Now().Format(time.RFC3339))

	if _, err := s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Body:   body,
	}); err != nil {
		return fmt.Errorf("failed to write to bucket: %w", err)
	}

	if _, err := s3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	}); err != nil {
		return fmt.Errorf("failed to delete from bucket: %w", err)
	}

	return nil
}

func (s *s3StagingStore) ClickHouseAccessMethod() string {
	return "S3"
}

func (s *s3StagingStore) BucketPath() string {
	return s.fullPath
}

func (s *s3StagingStore) KeyPrefix() string {
	return s.prefix
}
