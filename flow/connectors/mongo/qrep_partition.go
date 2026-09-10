package connmongo

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"slices"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

const (
	// partitionSampleOversample draws more samples than partitions so quantile
	// boundaries are well distributed even with clustered keys.
	partitionSampleOversample = 20
	// partitionSampleMaxSize caps sampling cost on very large collections.
	partitionSampleMaxSize = 100000
	// defaultStringSampleMaxSize caps sampling cost on very large collections when
	// PEERDB_MONGODB_STRING_SAMPLE_MAX_SIZE is unset or non-positive.
	defaultStringSampleMaxSize = 100000
)

// buildPartitions reads the collection's min and max _id (cheap, leverages the
// default _id index) and dispatches to a type-specific partitioner:
//   - ObjectID  -> sampling-based quantile boundaries when sampleObjectIDs is set (default),
//     or uniform division of the 12-byte ObjectID keyspace
//   - Int32/64  -> uniform division of the numeric range
//   - String    -> sampling-based quantile boundaries
//
// Mixed-type _id, Double, or any other type fall back to a full-table partition.
func (c *MongoConnector) buildPartitions(
	ctx context.Context,
	collection *mongo.Collection,
	numPartitions int64,
	sampleObjectIDs bool,
	env map[string]string,
) ([]*protos.QRepPartition, error) {
	minRaw, err := findBoundaryID(ctx, collection, Lower, c.config.ReadPreference)
	if err != nil {
		return nil, fmt.Errorf("failed to find min _id: %w", err)
	}
	if minRaw.IsZero() {
		c.logger.Info("[mongo] no documents found, falling back to full table partition")
		return utils.FullTablePartition(), nil
	}
	maxRaw, err := findBoundaryID(ctx, collection, Upper, c.config.ReadPreference)
	if err != nil {
		return nil, fmt.Errorf("failed to find max _id: %w", err)
	}
	if maxRaw.IsZero() {
		c.logger.Info("[mongo] no documents found, falling back to full table partition")
		return utils.FullTablePartition(), nil
	}

	switch {
	case minRaw.Type == bson.TypeObjectID && maxRaw.Type == bson.TypeObjectID:
		if sampleObjectIDs {
			return c.sampledObjectIDPartitions(ctx, collection, minRaw.ObjectID(), maxRaw.ObjectID(), numPartitions)
		}
		return c.uniformObjectIDPartitions(minRaw.ObjectID(), maxRaw.ObjectID(), numPartitions)
	case isNumericIDType(minRaw.Type) && isNumericIDType(maxRaw.Type):
		minVal, _ := rawValueToInt64(minRaw)
		maxVal, _ := rawValueToInt64(maxRaw)
		return c.numericPartitions(minVal, maxVal, numPartitions)
	case minRaw.Type == bson.TypeString && maxRaw.Type == bson.TypeString:
		return c.stringPartitions(ctx, collection, minRaw.StringValue(), maxRaw.StringValue(), numPartitions, env)
	default:
		c.logger.Info("[mongo] _id type not supported for partitioning (or mixed types), falling back to full table partition",
			slog.String("minType", minRaw.Type.String()),
			slog.String("maxType", maxRaw.Type.String()))
		return utils.FullTablePartition(), nil
	}
}

// uniformObjectIDPartitions divides the ObjectID keyspace uniformly using integer
// arithmetic on the full 12-byte value. Since the leading 4-byte timestamp is the
// most significant component, this naturally partitions by insertion time.
func (c *MongoConnector) uniformObjectIDPartitions(
	minID bson.ObjectID,
	maxID bson.ObjectID,
	numPartitions int64,
) ([]*protos.QRepPartition, error) {
	minInt := new(big.Int).SetBytes(minID[:])
	maxInt := new(big.Int).SetBytes(maxID[:])
	intRange := new(big.Int).Sub(maxInt, minInt)
	if intRange.Sign() <= 0 {
		c.logger.Info("[mongo] min/max ObjectID range is non-positive, falling back to full table partition")
		return utils.FullTablePartition(), nil
	}

	c.logger.Info("[mongo] using min/max ObjectID partitioning",
		slog.String("minID", minID.Hex()),
		slog.String("maxID", maxID.Hex()),
		slog.Int64("numPartitions", numPartitions))

	step := shared.BigIntDivCeil(intRange, big.NewInt(numPartitions))

	partitions := make([]*protos.QRepPartition, 0, numPartitions)
	for start := new(big.Int).Set(minInt); start.Cmp(maxInt) <= 0; start.Add(start, step) {
		end := new(big.Int).Add(start, step)
		end.Sub(end, big.NewInt(1))
		if end.Cmp(maxInt) > 0 {
			end.Set(maxInt)
		}
		startObjectID, err := bigIntToObjectID(start)
		if err != nil {
			return nil, err
		}
		endObjectID, err := bigIntToObjectID(end)
		if err != nil {
			return nil, err
		}
		partitions = append(partitions, &protos.QRepPartition{
			PartitionId: uuid.NewString(),
			Range: &protos.PartitionRange{
				Range: &protos.PartitionRange_ObjectIdRange{
					ObjectIdRange: &protos.ObjectIdPartitionRange{
						Start: startObjectID.Hex(),
						End:   endObjectID.Hex(),
					},
				},
			},
			FullTablePartition: false,
		})
	}

	return partitions, nil
}

// sampledObjectIDPartitions builds partitions for an ObjectID _id collection from
// quantile boundaries of a sample, because _ids are rarely spread evenly over the
// keyspace: insert rates change over time, and a few outlying timestamps far from
// the rest leave nearly all documents in a handful of uniform partitions. If sampling
// fails, it falls back to the uniform ObjectID division; if it yields too few
// boundaries, there are too few documents to split, so it uses a full table partition.
func (c *MongoConnector) sampledObjectIDPartitions(
	ctx context.Context,
	collection *mongo.Collection,
	minID bson.ObjectID,
	maxID bson.ObjectID,
	numPartitions int64,
) ([]*protos.QRepPartition, error) {
	if compareObjectIDs(minID, maxID) >= 0 {
		c.logger.Info("[mongo] ObjectID range is non-positive, falling back to full table partition")
		return utils.FullTablePartition(), nil
	}

	rawSamples, err := c.sampleIDs(ctx, collection, numPartitions, partitionSampleMaxSize)
	if err != nil {
		c.logger.Warn("[mongo] failed to sample ObjectID _ids, falling back to uniform ObjectID partitioning",
			slog.Any("error", err))
		return c.uniformObjectIDPartitions(minID, maxID, numPartitions)
	}
	samples := make([]bson.ObjectID, 0, len(rawSamples))
	for _, rv := range rawSamples {
		if rv.Type == bson.TypeObjectID {
			samples = append(samples, rv.ObjectID())
		}
	}

	ranges, err := computeObjectIDBoundaries(minID, maxID, samples, numPartitions)
	if err != nil {
		return nil, err
	}
	if len(ranges) < 2 {
		c.logger.Info("[mongo] insufficient ObjectID boundaries from sampling, falling back to full table partition",
			slog.Int("sampleCount", len(samples)))
		return utils.FullTablePartition(), nil
	}

	c.logger.Info("[mongo] using sampled ObjectID partitioning",
		slog.String("minID", minID.Hex()),
		slog.String("maxID", maxID.Hex()),
		slog.Int("numPartitions", len(ranges)),
		slog.Int("sampleCount", len(samples)))

	partitions := make([]*protos.QRepPartition, 0, len(ranges))
	for _, rng := range ranges {
		partitions = append(partitions, &protos.QRepPartition{
			PartitionId: uuid.NewString(),
			Range: &protos.PartitionRange{
				Range: &protos.PartitionRange_ObjectIdRange{
					ObjectIdRange: &protos.ObjectIdPartitionRange{
						Start: rng[0].Hex(),
						End:   rng[1].Hex(),
					},
				},
			},
			FullTablePartition: false,
		})
	}
	return partitions, nil
}

// numericPartitions divides a numeric (int32/int64) _id range uniformly. MongoDB
// sorts all numeric types by value, so integer min/max _ids cannot rule out
// fractional (double/decimal) _ids in-between. Therefore we use [start, end) to
// ensure contiguous boundaries.
func (c *MongoConnector) numericPartitions(
	minVal int64,
	maxVal int64,
	numPartitions int64,
) ([]*protos.QRepPartition, error) {
	if maxVal <= minVal {
		c.logger.Info("[mongo] numeric min/max range is non-positive, falling back to full table partition")
		return utils.FullTablePartition(), nil
	}

	ranges := utils.ComputeRanges(minVal, maxVal, numPartitions)
	c.logger.Info("[mongo] using numeric _id partitioning", slog.Int("numPartitions", len(ranges)))
	partitions := make([]*protos.QRepPartition, 0, len(ranges))
	for i, rng := range ranges {
		partitions = append(partitions, utils.CreateNumericPartition(rng[0], rng[1], i == len(ranges)-1))
	}
	return partitions, nil
}

// stringPartitions builds partitions for a string _id collection. Because string
// keys (e.g. package names) are not uniformly distributed, uniform division of the
// keyspace would be badly skewed; instead we sample the collection and pick quantile
// boundaries so each partition holds a roughly equal share of documents.
func (c *MongoConnector) stringPartitions(
	ctx context.Context,
	collection *mongo.Collection,
	minVal string,
	maxVal string,
	numPartitions int64,
	env map[string]string,
) ([]*protos.QRepPartition, error) {
	if minVal >= maxVal {
		c.logger.Info("[mongo] string min/max range is non-positive, falling back to full table partition")
		return utils.FullTablePartition(), nil
	}

	sampleMaxSize, err := internal.PeerDBMongoDBStringSampleMaxSize(ctx, env)
	if err != nil {
		return nil, fmt.Errorf("failed to read string sample max size: %w", err)
	}
	if sampleMaxSize <= 0 {
		sampleMaxSize = defaultStringSampleMaxSize
	}
	rawSamples, err := c.sampleIDs(ctx, collection, numPartitions, sampleMaxSize)
	if err != nil {
		return nil, err
	}
	samples := make([]string, 0, len(rawSamples))
	for _, rv := range rawSamples {
		if rv.Type == bson.TypeString {
			samples = append(samples, rv.StringValue())
		}
	}

	ranges := computeStringBoundaries(minVal, maxVal, samples, numPartitions)
	if len(ranges) < 2 {
		c.logger.Info("[mongo] insufficient string boundaries from sampling, falling back to full table partition",
			slog.Int("sampleCount", len(samples)))
		return utils.FullTablePartition(), nil
	}

	c.logger.Info("[mongo] using sampled string _id partitioning",
		slog.Int("numPartitions", len(ranges)),
		slog.Int("sampleCount", len(samples)))

	partitions := make([]*protos.QRepPartition, 0, len(ranges))
	for i, rng := range ranges {
		partitions = append(partitions, utils.CreateStringPartition(rng[0], rng[1], i == len(ranges)-1))
	}
	return partitions, nil
}

// sampleIDs draws a random sample of _id values, sorted by _id. $sample with a size
// below ~5% of the collection uses WiredTiger's random cursor, so this is cheap even
// on large collections; it honours the configured read preference (run on a
// secondary to avoid loading the primary). Callers keep the _id types they can
// partition on.
func (c *MongoConnector) sampleIDs(
	ctx context.Context,
	collection *mongo.Collection,
	numPartitions int64,
	sampleMaxSize int64,
) ([]bson.RawValue, error) {
	sampleSize := numPartitions * partitionSampleOversample
	if sampleSize > sampleMaxSize {
		sampleSize = sampleMaxSize
	}

	aggCmd := bson.D{
		{Key: "aggregate", Value: collection.Name()},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$sample", Value: bson.D{{Key: "size", Value: int32(sampleSize)}}}},
			bson.D{{Key: "$project", Value: bson.D{{Key: DefaultDocumentKeyColumnName, Value: 1}}}},
			bson.D{{Key: "$sort", Value: bson.D{{Key: DefaultDocumentKeyColumnName, Value: 1}}}},
		}},
		// Allow the $sort to spill to disk; at large sample sizes it can exceed the
		// 100 MiB in-memory aggregation limit.
		{Key: "allowDiskUse", Value: true},
		{Key: "cursor", Value: bson.D{}},
	}

	cursor, err := collection.Database().RunCommandCursor(ctx, aggCmd,
		options.RunCmd().SetReadPreference(protoToReadPref[c.config.ReadPreference]))
	if err != nil {
		return nil, fmt.Errorf("failed to sample _id values: %w", err)
	}
	defer cursor.Close(ctx)

	samples := make([]bson.RawValue, 0, sampleSize)
	for cursor.Next(ctx) {
		rv := cursor.Current.Lookup(DefaultDocumentKeyColumnName)
		// cursor.Current is only valid until the next call to Next
		rv.Value = bytes.Clone(rv.Value)
		samples = append(samples, rv)
	}
	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("cursor error while sampling _id values: %w", err)
	}
	return samples, nil
}

// computeStringBoundaries turns a pre-sorted (by database collation) sample of
// string _ids plus the real min/max into a contiguous set of ranges. Interior
// boundaries are quantiles of the (deduplicated) sample; the first range starts
// at the real min and the last range ends at the real max. All ranges except the
// last are half-open [start, end); the last is closed [start, end].
//
// samples must already be sorted in the database's collation order; this function
// does not re-sort them, to preserve collation semantics.
//
// It is pure (no I/O) to keep the boundary math unit-testable. Returns fewer ranges
// than numPartitions when the sample yields too few distinct interior boundaries.
func computeStringBoundaries(minVal string, maxVal string, samples []string, numPartitions int64) [][2]string {
	// Keep unique sampled values strictly inside (min, max), preserving order.
	// We use exact equality to filter boundaries: MongoDB guarantees all sampled
	// _ids are within [minVal, maxVal] by its own collation; only exact matches
	// with the boundary values would create zero-width partitions.
	seen := make(map[string]struct{}, len(samples))
	interior := make([]string, 0, len(samples))
	for _, s := range samples {
		if s == minVal || s == maxVal {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		interior = append(interior, s)
	}

	picked := pickQuantiles(interior, numPartitions)

	// Build ranges: [min, p0), [p0, p1), ..., [pLast-1, pLast), [pLast, max].
	// The last range is closed (end_inclusive=true); all others are half-open.
	starts := append([]string{minVal}, picked...)
	ranges := make([][2]string, len(starts))
	for i := range starts {
		var end string
		if i+1 < len(starts) {
			end = starts[i+1]
		} else {
			end = maxVal
		}
		ranges[i] = [2]string{starts[i], end}
	}
	return ranges
}

// computeObjectIDBoundaries turns a sample of ObjectID _ids plus the real min/max
// into a contiguous set of closed ranges. Interior boundaries are quantiles of the
// (deduplicated) sample, so ranges hold roughly equal shares of the documents however
// the _ids are spread over the keyspace; the first range starts at the real min and
// the last ends at the real max. Each range ends one before the next range starts,
// matching the inclusive bounds of ObjectID partitions.
//
// It is pure (no I/O) to keep the boundary math unit-testable. Returns fewer ranges
// than numPartitions when the sample yields too few distinct interior boundaries.
func computeObjectIDBoundaries(
	minID bson.ObjectID,
	maxID bson.ObjectID,
	samples []bson.ObjectID,
	numPartitions int64,
) ([][2]bson.ObjectID, error) {
	// Keep unique sampled _ids strictly inside (min, max). Samples can fall outside
	// when documents are inserted after the bounds were read.
	interior := make([]bson.ObjectID, 0, len(samples))
	for _, s := range samples {
		if compareObjectIDs(s, minID) > 0 && compareObjectIDs(s, maxID) < 0 {
			interior = append(interior, s)
		}
	}
	slices.SortFunc(interior, compareObjectIDs)
	interior = slices.Compact(interior)

	picked := pickQuantiles(interior, numPartitions)

	// Build ranges: [min, p0-1], [p0, p1-1], ..., [pLast, max].
	ranges := make([][2]bson.ObjectID, 0, len(picked)+1)
	start := minID
	for _, boundary := range picked {
		end, err := bigIntToObjectID(new(big.Int).Sub(new(big.Int).SetBytes(boundary[:]), big.NewInt(1)))
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, [2]bson.ObjectID{start, end})
		start = boundary
	}
	return append(ranges, [2]bson.ObjectID{start, maxID}), nil
}

// pickQuantiles picks numPartitions-1 evenly spaced boundaries from sorted, distinct
// interior values, or all of them when there are too few.
func pickQuantiles[T any](interior []T, numPartitions int64) []T {
	desiredBoundaries := numPartitions - 1
	if int64(len(interior)) <= desiredBoundaries {
		return interior
	}
	picked := make([]T, 0, desiredBoundaries)
	for i := int64(1); i <= desiredBoundaries; i++ {
		picked = append(picked, interior[i*int64(len(interior))/numPartitions])
	}
	return picked
}

// compareObjectIDs orders ObjectIDs the way MongoDB does: bytewise.
func compareObjectIDs(a, b bson.ObjectID) int {
	return bytes.Compare(a[:], b[:])
}

// bigIntToObjectID converts a big.Int back to a 12-byte ObjectID.
func bigIntToObjectID(n *big.Int) (bson.ObjectID, error) {
	var oid bson.ObjectID
	if n.BitLen() > 96 {
		return oid, fmt.Errorf("big.Int value exceeds 96 bits (ObjectID size)")
	}
	n.FillBytes(oid[:])
	return oid, nil
}

func isNumericIDType(t bson.Type) bool {
	return t == bson.TypeInt32 || t == bson.TypeInt64
}

func rawValueToInt64(rv bson.RawValue) (int64, bool) {
	switch rv.Type {
	case bson.TypeInt32:
		return int64(rv.Int32()), true
	case bson.TypeInt64:
		return rv.Int64(), true
	default:
		return 0, false
	}
}

type Boundary int

const (
	Lower Boundary = 1
	Upper Boundary = -1
)

// findBoundaryID returns the lower- or upper-bound _id of a collection
func findBoundaryID(
	ctx context.Context,
	collection *mongo.Collection,
	boundary Boundary,
	readPreference protos.ReadPreference,
) (bson.RawValue, error) {
	findCmd := bson.D{
		{Key: "find", Value: collection.Name()},
		{Key: "sort", Value: bson.D{{Key: DefaultDocumentKeyColumnName, Value: boundary}}},
		{Key: "limit", Value: 1},
		{Key: "projection", Value: bson.D{{Key: DefaultDocumentKeyColumnName, Value: 1}}},
	}

	cursor, err := collection.Database().RunCommandCursor(ctx, findCmd, options.RunCmd().SetReadPreference(protoToReadPref[readPreference]))
	if err != nil {
		return bson.RawValue{}, fmt.Errorf("failed to run find command: %w", err)
	}
	defer cursor.Close(ctx)

	if !cursor.Next(ctx) {
		if err := cursor.Err(); err != nil {
			return bson.RawValue{}, fmt.Errorf("cursor error: %w", err)
		}
		// no results
		return bson.RawValue{}, nil
	}
	return cursor.Current.Lookup(DefaultDocumentKeyColumnName), nil
}
