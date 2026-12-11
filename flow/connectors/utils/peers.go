package utils

import (
	"context"
	"fmt"
	"log/slog"

	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func CreatePeerNoValidate(
	ctx context.Context,
	pool shared.CatalogPool,
	peer *protos.Peer,
	allowUpdate bool,
) (*protos.CreatePeerResponse, error) {
	config := peer.Config
	peerType := peer.Type
	wrongConfigResponse := &protos.CreatePeerResponse{
		Status: protos.CreatePeerStatus_FAILED,
		Message: fmt.Sprintf("invalid config for %s peer %s: %T",
			peerType, peer.Name, config),
	}
	var innerConfig proto.Message
	switch peerType {
	case protos.DBType_POSTGRES:
		pgConfigObject, ok := config.(*protos.Peer_PostgresConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = pgConfigObject.PostgresConfig
	case protos.DBType_SNOWFLAKE:
		sfConfigObject, ok := config.(*protos.Peer_SnowflakeConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = sfConfigObject.SnowflakeConfig
	case protos.DBType_BIGQUERY:
		bqConfigObject, ok := config.(*protos.Peer_BigqueryConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = bqConfigObject.BigqueryConfig
	case protos.DBType_S3:
		s3ConfigObject, ok := config.(*protos.Peer_S3Config)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = s3ConfigObject.S3Config
	case protos.DBType_MYSQL:
		myConfigObject, ok := config.(*protos.Peer_MysqlConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = myConfigObject.MysqlConfig
	case protos.DBType_CLICKHOUSE:
		chConfigObject, ok := config.(*protos.Peer_ClickhouseConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = chConfigObject.ClickhouseConfig
	case protos.DBType_KAFKA:
		kaConfigObject, ok := config.(*protos.Peer_KafkaConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = kaConfigObject.KafkaConfig
	case protos.DBType_PUBSUB:
		psConfigObject, ok := config.(*protos.Peer_PubsubConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = psConfigObject.PubsubConfig
	case protos.DBType_EVENTHUBS:
		ehConfigObject, ok := config.(*protos.Peer_EventhubGroupConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = ehConfigObject.EventhubGroupConfig
	case protos.DBType_ELASTICSEARCH:
		esConfigObject, ok := config.(*protos.Peer_ElasticsearchConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = esConfigObject.ElasticsearchConfig
	case protos.DBType_MONGO:
		mongoConfigObject, ok := config.(*protos.Peer_MongoConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = mongoConfigObject.MongoConfig
	case protos.DBType_COCKROACHDB:
		crdbConfigObject, ok := config.(*protos.Peer_CockroachdbConfig)
		if !ok {
			return wrongConfigResponse, nil
		}
		innerConfig = crdbConfigObject.CockroachdbConfig
	default:
		return wrongConfigResponse, nil
	}

	encodedConfig, encodingErr := proto.Marshal(innerConfig)
	if encodingErr != nil {
		slog.ErrorContext(ctx, fmt.Sprintf("failed to encode peer configuration for %s peer %s : %v",
			peer.Type, peer.Name, encodingErr))
		return nil, encodingErr
	}

	encryptedConfig, keyID, err := encryptPeerOptions(ctx, encodedConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt peer configuration: %w", err)
	}

	onConflict := "NOTHING"
	if allowUpdate {
		// mirrors refer to a peer by id, so an update must not turn it into a peer of another type
		onConflict = "UPDATE SET type = $2,options = $3,enc_key_id = $4 WHERE peers.type = EXCLUDED.type"
	}

	tag, err := pool.Exec(ctx, `
		INSERT INTO peers (name, type, options, enc_key_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (name) DO `+onConflict,
		peer.Name, peerType, encryptedConfig, keyID,
	)
	if err != nil {
		return &protos.CreatePeerResponse{
			Status: protos.CreatePeerStatus_FAILED,
			Message: fmt.Sprintf("failed to upsert into peers table for %s peer %s: %s",
				peer.Type, peer.Name, err.Error()),
		}, nil
	}
	if allowUpdate && tag.RowsAffected() == 0 {
		return &protos.CreatePeerResponse{
			Status: protos.CreatePeerStatus_FAILED,
			Message: fmt.Sprintf("peer %s already exists with a type other than %s, drop it before creating a %s peer with this name",
				peer.Name, peer.Type, peer.Type),
		}, nil
	}

	return &protos.CreatePeerResponse{
		Status:  protos.CreatePeerStatus_CREATED,
		Message: "",
	}, nil
}

func encryptPeerOptions(ctx context.Context, peerOptions []byte) ([]byte, string, error) {
	key, err := internal.PeerDBCurrentEncKey(ctx)
	if err != nil {
		return nil, "", fmt.Errorf("failed to get current encryption key: %w", err)
	}

	encrypted, err := key.Encrypt(peerOptions)
	if err != nil {
		return nil, "", fmt.Errorf("failed to encrypt peer options: %w", err)
	}

	return encrypted, key.ID, nil
}
