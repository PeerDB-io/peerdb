package mongo

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

const (
	MinSupportedVersion    = "4.4.0"
	MinOplogRetentionHours = 24

	ReplicaSet     = "ReplicaSet"
	ShardedCluster = "ShardedCluster"

	AtlasDomain      = ".mongodb.net"
	DocumentDBDomain = "docdb.amazonaws.com"
)

var RequiredRoles = [...]string{"readAnyDatabase", "clusterMonitor"}

func ValidateServerCompatibility(ctx context.Context, client *mongo.Client) error {
	buildInfo, err := GetBuildInfo(ctx, client)
	if err != nil {
		return err
	}

	if cmp, err := CompareServerVersions(buildInfo.Version, MinSupportedVersion); err != nil {
		return err
	} else if cmp < 0 {
		return fmt.Errorf("require minimum mongo version %s", MinSupportedVersion)
	}

	validateStorageEngine := func(instanceCtx context.Context, instanceClient *mongo.Client) error {
		ss, err := GetServerStatus(instanceCtx, instanceClient)
		if err != nil {
			return err
		}

		// DocumentDB does not provide storage engine info, so we skip this validation
		isDocumentDB := strings.Contains(ss.Host, DocumentDBDomain)
		if ss.StorageEngine.Name != "wiredTiger" && !isDocumentDB {
			return fmt.Errorf("storage engine %s is not supported", ss.StorageEngine.Name)
		}
		return nil
	}

	topologyType, err := GetTopologyType(ctx, client)
	if err != nil {
		return err
	}

	if topologyType == ReplicaSet {
		return validateStorageEngine(ctx, client)
	} else {
		// TODO: run validation on shard
		return nil
	}
}

func ValidateUserRoles(ctx context.Context, client *mongo.Client) error {
	connectionStatus, err := GetConnectionStatus(ctx, client)
	if err != nil {
		return err
	}

	for _, requiredRole := range RequiredRoles {
		if !slices.ContainsFunc(connectionStatus.AuthInfo.AuthenticatedUserRoles, func(r Role) bool {
			return r.Role == requiredRole
		}) {
			return fmt.Errorf("missing required role: %s", requiredRole)
		}
	}

	return nil
}

func ValidateOplogRetention(ctx context.Context, client *mongo.Client) error {
	validateOplogRetention := func(instanceCtx context.Context, instanceClient *mongo.Client) error {
		ss, err := GetServerStatus(instanceCtx, instanceClient)
		if err != nil {
			return err
		}

		// DocumentDB does not provide oplog retention hours, so we skip this validation
		isDocumentDB := strings.Contains(ss.Host, DocumentDBDomain)
		if (ss.OplogTruncation.OplogMinRetentionHours == 0 ||
			ss.OplogTruncation.OplogMinRetentionHours < MinOplogRetentionHours) && !isDocumentDB {
			return fmt.Errorf("oplog retention must be set to >= 24 hours, but got %f",
				ss.OplogTruncation.OplogMinRetentionHours)
		}
		return nil
	}

	topology, err := GetTopologyType(ctx, client)
	if err != nil {
		return err
	}
	if topology == ReplicaSet {
		return validateOplogRetention(ctx, client)
	} else {
		// TODO: run validation on shard
		return nil
	}
}

type collectionRef struct {
	Database   string `bson:"database"`
	Collection string `bson:"collection"`
}

func listChangeStreamsCollections(ctx context.Context, client *mongo.Client) ([]collectionRef, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	cmd := bson.D{
		{Key: "aggregate", Value: 1},
		{Key: "pipeline", Value: mongo.Pipeline{
			{{Key: "$listChangeStreams", Value: 1}},
		}},
		{Key: "cursor", Value: bson.D{
			{Key: "batchSize", Value: 1000},
		}},
	}

	cursor, err := client.Database("admin").RunCommandCursor(ctx, cmd)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var results []collectionRef
	if err := cursor.All(ctx, &results); err != nil {
		return nil, err
	}
	return results, nil
}

func collectionsWithoutChangeStreams(tables []*common.QualifiedTable, enabled []collectionRef) []common.QualifiedTable {
	var missing []common.QualifiedTable
	for _, t := range tables {
		if !slices.ContainsFunc(enabled, func(e collectionRef) bool {
			// NB: if e.Database is empty, the changestream covers all DBs.
			// if e.Collection is empty, the changestream covers all collections
			// in that DB.
			return (e.Database == "" || e.Database == t.Namespace) &&
				(e.Collection == "" || e.Collection == t.Table)
		}) {
			missing = append(missing, *t)
		}
	}
	return missing
}

func ValidateDocumentDBChangeStreams(ctx context.Context, client *mongo.Client, tables []*common.QualifiedTable) error {
	ss, err := GetServerStatus(ctx, client)
	if err != nil {
		return fmt.Errorf("failed to get server status: %w", err)
	}
	if !strings.Contains(ss.Host, DocumentDBDomain) {
		// Not DocumentDB.
		return nil
	}

	enabled, err := listChangeStreamsCollections(ctx, client)
	if err != nil {
		return fmt.Errorf("failed to list DocumentDB change streams: %w", err)
	}
	if missing := collectionsWithoutChangeStreams(tables, enabled); len(missing) > 0 {
		return &common.ChangeStreamsNotEnabledError{Tables: missing}
	}
	return nil
}

func ValidateCollections(ctx context.Context, client *mongo.Client, tables []*common.QualifiedTable) error {
	databaseCollectionsMapping := make(map[string][]string)

	for _, t := range tables {
		databaseCollectionsMapping[t.Namespace] = append(databaseCollectionsMapping[t.Namespace], t.Table)
	}

	var missingTables []common.QualifiedTable
	for database, collections := range databaseCollectionsMapping {
		allCollections, err := GetCollectionNames(ctx, client, database)
		if err != nil {
			return fmt.Errorf("failed to get collections: %w", err)
		}
		for _, col := range collections {
			if !slices.Contains(allCollections, col) {
				missingTables = append(missingTables, common.QualifiedTable{Namespace: database, Table: col})
			}
		}
	}
	if len(missingTables) > 0 {
		return common.NewSourceTablesMissingError(missingTables)
	}
	return nil
}

// ValidatePreAndPostImages checks that changeStreamPreAndPostImages is enabled on every collection in
// tables. Without it, a change stream never provides the document as it stood before a change.
func ValidatePreAndPostImages(ctx context.Context, client *mongo.Client, tables []*common.QualifiedTable) error {
	databaseCollectionsMapping := make(map[string][]string)
	for _, t := range tables {
		databaseCollectionsMapping[t.Namespace] = append(databaseCollectionsMapping[t.Namespace], t.Table)
	}

	var disabledTables []string
	for database, collections := range databaseCollectionsMapping {
		specs, err := client.Database(database).ListCollectionSpecifications(ctx,
			bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: collections}}}})
		if err != nil {
			return fmt.Errorf("failed to get collection options: %w", err)
		}
		enabledCollections := make(map[string]struct{}, len(specs))
		for i := range specs {
			if enabled, ok := specs[i].Options.Lookup("changeStreamPreAndPostImages", "enabled").BooleanOK(); ok && enabled {
				enabledCollections[specs[i].Name] = struct{}{}
			}
		}
		for _, col := range collections {
			if _, ok := enabledCollections[col]; !ok {
				disabledTables = append(disabledTables, database+"."+col)
			}
		}
	}
	if len(disabledTables) > 0 {
		slices.Sort(disabledTables)
		return fmt.Errorf("delete pre-images require changeStreamPreAndPostImages to be enabled on collections %s, "+
			"e.g. db.runCommand({collMod: \"<collection>\", changeStreamPreAndPostImages: {enabled: true}})",
			strings.Join(disabledTables, ", "))
	}
	return nil
}

func GetTopologyType(ctx context.Context, client *mongo.Client) (string, error) {
	hello, err := GetHelloResponse(ctx, client)
	if err != nil {
		return "", err
	}

	// Only replica set has 'hosts' field
	// https://www.mongodb.com/docs/manual/reference/command/hello/#mongodb-data-hello.hosts
	if len(hello.Hosts) > 0 {
		return ReplicaSet, nil
	}

	// Only sharded cluster has 'msg' field, and equals to 'isdbgrid'
	// https://www.mongodb.com/docs/manual/reference/command/hello/#mongodb-data-hello.msg
	if hello.Msg == "isdbgrid" {
		return ShardedCluster, nil
	}
	return "", fmt.Errorf("topology type must be ReplicaSet or ShardedCluster")
}
