package middleware

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
)

var GrpcFullServiceName = protos.FlowService_ServiceDesc.ServiceName

// RequestLoggingMiddleware always logs failed requests, so handlers should return errors without logging them.
// Received/completed logs are gated behind PEERDB_API_REQUEST_LOGGING_ENABLED.
func RequestLoggingMiddleware(ctx context.Context) grpc.UnaryServerInterceptor {
	logRequests := internal.PeerDBRAPIRequestLoggingEnabled(ctx)
	httpMethodMapping := BuildHttpMethodMapping(ctx)
	logFieldMapping := BuildLogFieldMapping(ctx)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		attrs := []any{
			slog.String("method", info.FullMethod),
			slog.String("httpMethod", httpMethodMapping[info.FullMethod]),
		}
		if m, ok := req.(proto.Message); ok {
			attrs = appendLogFieldAttrs(attrs, m.ProtoReflect(), logFieldMapping[info.FullMethod])
		}
		startTime := time.Now()
		if logRequests {
			slog.InfoContext(ctx, "Received gRPC request", attrs...)
		}

		resp, err := handler(ctx, req)
		if err != nil {
			slog.ErrorContext(ctx, "gRPC request failed",
				append(attrs, slog.Any("error", err), slog.Duration("duration", time.Since(startTime)))...)
		} else if logRequests {
			slog.InfoContext(ctx, "gRPC request completed successfully",
				append(attrs, slog.Duration("duration", time.Since(startTime)))...)
		}
		return resp, err
	}
}

func flowServiceDescriptor(ctx context.Context) protoreflect.ServiceDescriptor {
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(GrpcFullServiceName))
	if err != nil {
		slog.WarnContext(ctx, "failed to find descriptor for "+GrpcFullServiceName, slog.Any("error", err))
		return nil
	}
	serviceDesc, ok := desc.(protoreflect.ServiceDescriptor)
	if !ok {
		slog.WarnContext(ctx, string(desc.FullName())+" is not a service descriptor")
		return nil
	}
	return serviceDesc
}

func grpcMethodName(serviceDesc protoreflect.ServiceDescriptor, method protoreflect.MethodDescriptor) string {
	return fmt.Sprintf("/%s/%s", serviceDesc.FullName(), method.Name())
}

func BuildHttpMethodMapping(ctx context.Context) map[string]string {
	serviceDesc := flowServiceDescriptor(ctx)
	if serviceDesc == nil {
		return nil
	}
	mapping := make(map[string]string)
	for i := range serviceDesc.Methods().Len() {
		method := serviceDesc.Methods().Get(i)
		grpcMethod := grpcMethodName(serviceDesc, method)
		if rule, ok := proto.GetExtension(method.Options(), annotations.E_Http).(*annotations.HttpRule); ok {
			var httpMethod string
			switch rule.Pattern.(type) {
			case *annotations.HttpRule_Get:
				httpMethod = "GET"
			case *annotations.HttpRule_Post:
				httpMethod = "POST"
			case *annotations.HttpRule_Put:
				httpMethod = "PUT"
			case *annotations.HttpRule_Delete:
				httpMethod = "DELETE"
			default:
				httpMethod = "OTHER"
			}
			mapping[grpcMethod] = httpMethod
		}
	}
	return mapping
}

// logField is a request field annotated with peerdb_log_key, reached from the request message through path.
type logField struct {
	key  string
	path []protoreflect.FieldDescriptor
}

// BuildLogFieldMapping maps each gRPC method to the request fields annotated with peerdb_log_key.
func BuildLogFieldMapping(ctx context.Context) map[string][]logField {
	serviceDesc := flowServiceDescriptor(ctx)
	if serviceDesc == nil {
		return nil
	}
	mapping := make(map[string][]logField)
	for i := range serviceDesc.Methods().Len() {
		method := serviceDesc.Methods().Get(i)
		if fields := collectLogFields(method.Input(), nil, nil, nil); len(fields) > 0 {
			mapping[grpcMethodName(serviceDesc, method)] = fields
		}
	}
	return mapping
}

func collectLogFields(
	msg protoreflect.MessageDescriptor, ancestors []protoreflect.FullName, path []protoreflect.FieldDescriptor, fields []logField,
) []logField {
	if slices.Contains(ancestors, msg.FullName()) {
		return fields
	}
	ancestors = append(ancestors, msg.FullName())
	for i := range msg.Fields().Len() {
		fd := msg.Fields().Get(i)
		if fd.IsList() || fd.IsMap() {
			continue
		}
		fieldPath := append(slices.Clone(path), fd)
		switch fd.Kind() {
		case protoreflect.StringKind:
			if key := proto.GetExtension(fd.Options(), protos.E_PeerdbLogKey).(string); key != "" {
				fields = append(fields, logField{key: key, path: fieldPath})
			}
		case protoreflect.MessageKind:
			fields = collectLogFields(fd.Message(), ancestors, fieldPath, fields)
		}
	}
	return fields
}

func appendLogFieldAttrs(attrs []any, msg protoreflect.Message, fields []logField) []any {
	for _, f := range fields {
		if v := stringAtPath(msg, f.path); v != "" {
			attrs = append(attrs, slog.String(f.key, v))
		}
	}
	return attrs
}

func stringAtPath(msg protoreflect.Message, path []protoreflect.FieldDescriptor) string {
	for _, fd := range path[:len(path)-1] {
		if !msg.Has(fd) {
			return ""
		}
		msg = msg.Get(fd).Message()
	}
	return msg.Get(path[len(path)-1]).String()
}
