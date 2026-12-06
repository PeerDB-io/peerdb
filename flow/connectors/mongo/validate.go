package connmongo

import (
	"context"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	shared_mongo "github.com/PeerDB-io/peerdb/flow/pkg/mongo"
)

func (c *MongoConnector) ValidateCheck(ctx context.Context) error {
	if err := shared_mongo.ValidateUserRoles(ctx, c.client); err != nil {
		return err
	}

	if err := shared_mongo.ValidateServerCompatibility(ctx, c.client); err != nil {
		return err
	}

	return nil
}

func (c *MongoConnector) ValidateMirrorSource(ctx context.Context, cfg *protos.FlowConnectionConfigsCore) error {
	if err := c.ValidateCollections(ctx, cfg.TableMappings); err != nil {
		return err
	}

	// no need to check oplog retention for initial-snapshot-only mirrors
	if cfg.DoInitialSnapshot && cfg.InitialSnapshotOnly {
		return nil
	}

	if err := c.ValidateDeletePreimage(ctx, cfg.TableMappings); err != nil {
		return err
	}

	return shared_mongo.ValidateOplogRetention(ctx, c.client)
}

func (c *MongoConnector) ValidateCollections(ctx context.Context, tableMappings []*protos.TableMapping) error {
	tables := make([]*common.QualifiedTable, 0, len(tableMappings))
	for _, tm := range tableMappings {
		t, err := common.ParseTableIdentifier(tm.SourceTableIdentifier)
		if err != nil {
			return err
		}
		tables = append(tables, t)
	}
	return shared_mongo.ValidateCollections(ctx, c.client, tables)
}

// ValidateDeletePreimage checks that changeStreamPreAndPostImages is enabled on the collections whose table
// mapping enables delete pre-images.
func (c *MongoConnector) ValidateDeletePreimage(ctx context.Context, tableMappings []*protos.TableMapping) error {
	var tables []*common.QualifiedTable
	for _, tm := range tableMappings {
		if tm.MongoConfig.GetDeletePreimage() {
			t, err := common.ParseTableIdentifier(tm.SourceTableIdentifier)
			if err != nil {
				return err
			}
			tables = append(tables, t)
		}
	}
	if len(tables) == 0 {
		return nil
	}
	return shared_mongo.ValidatePreAndPostImages(ctx, c.client, tables)
}
