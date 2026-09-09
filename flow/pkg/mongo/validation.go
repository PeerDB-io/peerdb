package mongo

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

const (
	MinSupportedVersion    = "4.4.0"
	MinOplogRetentionHours = 24

	ReplicaSet     = "ReplicaSet"
	ShardedCluster = "ShardedCluster"

	AtlasDomain      = ".mongodb.net"
	DocumentDBDomain = "docdb.amazonaws.com"
	FirestoreDomain  = ".firestore.goog"
)

var RequiredRoles = [...]string{"readAnyDatabase", "clusterMonitor"}

// RequiredActions are the privilege actions the connector needs when a deployment
// reports privilege-based auth without named roles (e.g. Firestore MongoDB compatibility).
var RequiredActions = [...]string{"find", "listCollections", "changeStream"}

// IsFirestore reports whether the URI points at a Firestore MongoDB-compatible endpoint.
func IsFirestore(uri string) bool {
	return strings.Contains(uri, FirestoreDomain)
}

// DatabaseFromURI returns the default database encoded in a MongoDB URI path, if any.
func DatabaseFromURI(uri string) string {
	connStr, err := connstring.Parse(uri)
	if err != nil {
		return ""
	}
	return connStr.Database
}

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

// ValidateUserPrivileges validates action-based privileges for deployments that do not
// expose named roles (e.g. Firestore MongoDB compatibility). It requires the actions in
// RequiredActions to be granted so both snapshot (find/listCollections) and CDC
// (changeStream) can operate.
func ValidateUserPrivileges(ctx context.Context, client *mongo.Client) error {
	connectionStatus, err := GetConnectionStatusWithPrivileges(ctx, client)
	if err != nil {
		return err
	}

	granted := make(map[string]struct{})
	for _, privilege := range connectionStatus.AuthInfo.AuthenticatedUserPrivileges {
		for _, action := range privilege.Actions {
			granted[action] = struct{}{}
		}
	}

	for _, requiredAction := range RequiredActions {
		if _, ok := granted[requiredAction]; !ok {
			return fmt.Errorf("missing required privilege action: %s", requiredAction)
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
