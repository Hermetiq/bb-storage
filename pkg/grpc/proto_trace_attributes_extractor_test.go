package grpc_test

import (
	"context"
	"encoding/base64"
	"net"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/buildbarn/bb-storage/pkg/proto/fsac"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	tracetest "go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"go.uber.org/mock/gomock"
)

func TestProtoTraceAttributesExtractor(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Common definitions used by the tests below.
	span := mock.NewMockSpan(ctrl)
	ctxWithSpan := trace.ContextWithSpan(ctx, span)

	t.Run("BytesAndUnsigned", func(t *testing.T) {
		fullMethod := "/buildbarn.fsac.FileSystemAccessCache/GetFileSystemAccessProfile"
		request := &fsac.GetFileSystemAccessProfileRequest{
			InstanceName:   "default-scheduler",
			DigestFunction: remoteexecution.DigestFunction_SHA256,
			ReducedActionDigest: &remoteexecution.Digest{
				Hash:      "abcd",
				SizeBytes: 123,
			},
		}
		response := &fsac.FileSystemAccessProfile{
			BloomFilter:              []byte{0x01, 0x02, 0x03},
			BloomFilterHashFunctions: 7,
		}

		extractor := bb_grpc.NewProtoTraceAttributesExtractor(map[string]*configuration.TracingMethodConfiguration{
			fullMethod: {
				AttributesFromFirstResponseMessage: []string{
					"bloom_filter",
					"bloom_filter_hash_functions",
				},
			},
		}, mock.NewMockErrorLogger(ctrl))

		handler := mock.NewMockUnaryHandler(ctrl)
		span.EXPECT().IsRecording().Return(true)
		handler.EXPECT().Call(ctxWithSpan, request).Return(response, nil)
		span.EXPECT().SetAttributes([]attribute.KeyValue{
			attribute.String("response.bloom_filter", base64.StdEncoding.EncodeToString([]byte{0x01, 0x02, 0x03})),
			attribute.Int64("response.bloom_filter_hash_functions", 7),
		})

		observedResponse, err := extractor.InterceptUnaryServer(ctxWithSpan, request, &grpc.UnaryServerInfo{
			FullMethod: fullMethod,
		}, handler.Call)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse.(proto.Message))
	})

	exampleUnaryFullMethod := "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"
	exampleUnaryRequest := &remoteexecution.GetCapabilitiesRequest{
		InstanceName: "default-scheduler",
	}
	exampleUnaryResponse := &remoteexecution.ServerCapabilities{
		CacheCapabilities: &remoteexecution.CacheCapabilities{
			DigestFunctions: []remoteexecution.DigestFunction_Value{
				remoteexecution.DigestFunction_MD5,
				remoteexecution.DigestFunction_SHA256,
			},
			MaxBatchTotalSizeBytes: 1 << 20,
		},
		ExecutionCapabilities: &remoteexecution.ExecutionCapabilities{
			ExecEnabled:             true,
			SupportedNodeProperties: []string{"CTime", "MTime"},
		},
	}

	errorLogger := mock.NewMockErrorLogger(ctrl)
	extractor := bb_grpc.NewProtoTraceAttributesExtractor(map[string]*configuration.TracingMethodConfiguration{
		exampleUnaryFullMethod: {
			AttributesFromFirstRequestMessage: []string{
				// Valid:
				"instance_name",

				// Invalid.
				"",
			},
			AttributesFromFirstResponseMessage: []string{
				// Valid.
				"cache_capabilities.digest_functions",
				"cache_capabilities.max_batch_total_size_bytes",
				"execution_capabilities.exec_enabled",
				"execution_capabilities.supported_node_properties",
				"low_api_version.major",

				// Invalid.
				"cache_capabilities",
				"nonexistent",
				"execution_capabilities.execution_priority_capabilities.priorities.min_priority",
			},
		},
	}, errorLogger)

	t.Run("InterceptUnaryServer", func(t *testing.T) {
		handler := mock.NewMockUnaryHandler(ctrl)

		t.Run("NoSpanInContext", func(t *testing.T) {
			// If there is no tracing span in the context,
			// the call should be forwarded in literal form.
			handler.EXPECT().Call(ctx, exampleUnaryRequest).Return(exampleUnaryResponse, nil)

			observedResponse, err := extractor.InterceptUnaryServer(ctx, exampleUnaryRequest, &grpc.UnaryServerInfo{
				FullMethod: exampleUnaryFullMethod,
			}, handler.Call)
			require.NoError(t, err)
			testutil.RequireEqualProto(t, exampleUnaryResponse, observedResponse.(proto.Message))
		})

		t.Run("UnknownMethod", func(t *testing.T) {
			// Methods for which we've not specified a
			// configuration should have their calls
			// forwarded in literal form.
			request := &remoteexecution.UpdateActionResultRequest{
				InstanceName: "default-scheduler",
			}
			response := &remoteexecution.ActionResult{}
			handler.EXPECT().Call(ctxWithSpan, request).Return(response, nil)

			observedResponse, err := extractor.InterceptUnaryServer(ctxWithSpan, request, &grpc.UnaryServerInfo{
				FullMethod: "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult",
			}, handler.Call)
			require.NoError(t, err)
			testutil.RequireEqualProto(t, response, observedResponse.(proto.Message))
		})

		t.Run("NonRecordingSpan", func(t *testing.T) {
			// If the span is not recording, we shouldn't
			// spend any effort inspecting the request and
			// response.
			span.EXPECT().IsRecording().Return(false)
			handler.EXPECT().Call(ctxWithSpan, exampleUnaryRequest).Return(exampleUnaryResponse, nil)

			observedResponse, err := extractor.InterceptUnaryServer(ctxWithSpan, exampleUnaryRequest, &grpc.UnaryServerInfo{
				FullMethod: exampleUnaryFullMethod,
			}, handler.Call)
			require.NoError(t, err)
			testutil.RequireEqualProto(t, exampleUnaryResponse, observedResponse.(proto.Message))
		})

		t.Run("RecordingSpan", func(t *testing.T) {
			// The first time we have a recording span, we
			// should use protoreflect to create extractors
			// for each of the attributes. This should cause
			// any configuration errors to be reported.
			span.EXPECT().IsRecording().Return(true)
			errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.InvalidArgument, "Failed to create extractor for attribute \"request\": Attribute name does not contain any fields")))
			errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.InvalidArgument, "Failed to create extractor for attribute \"response.cache_capabilities\": Field \"cache_capabilities\" does not have a boolean, enumeration, floating point, integer, bytes or string type")))
			errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.InvalidArgument, "Failed to create extractor for attribute \"response.nonexistent\": Field \"nonexistent\" does not exist")))
			errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.InvalidArgument, "Failed to create extractor for attribute \"response.execution_capabilities.execution_priority_capabilities.priorities.min_priority\": Field \"priorities\" does not refer to a singular message")))
			span.EXPECT().SetAttributes([]attribute.KeyValue{
				attribute.String("request.instance_name", "default-scheduler"),
			})
			handler.EXPECT().Call(ctxWithSpan, exampleUnaryRequest).Return(exampleUnaryResponse, nil)
			span.EXPECT().SetAttributes([]attribute.KeyValue{
				attribute.StringSlice("response.cache_capabilities.digest_functions", []string{"MD5", "SHA256"}),
				attribute.Int64("response.cache_capabilities.max_batch_total_size_bytes", 1<<20),
				attribute.Bool("response.execution_capabilities.exec_enabled", true),
				attribute.StringSlice("response.execution_capabilities.supported_node_properties", []string{"CTime", "MTime"}),
			})

			observedResponse, err := extractor.InterceptUnaryServer(ctxWithSpan, exampleUnaryRequest, &grpc.UnaryServerInfo{
				FullMethod: exampleUnaryFullMethod,
			}, handler.Call)
			require.NoError(t, err)
			testutil.RequireEqualProto(t, exampleUnaryResponse, observedResponse.(proto.Message))
		})
	})

	// TODO: Add testing coverage for streaming RPCs.
}

// spanAttributesMap converts a slice of OpenTelemetry attributes into a
// map, keyed by attribute key.
func spanAttributesMap(attrs []attribute.KeyValue) map[attribute.Key]attribute.Value {
	m := make(map[attribute.Key]attribute.Value, len(attrs))
	for _, kv := range attrs {
		m[kv.Key] = kv.Value
	}
	return m
}

// TestProtoTraceAttributesExtractor_ClientStatsHandler verifies that the
// client stats handler attaches payload attributes to the otelgrpc
// client span, exercising the real stats-handler combination ordering
// (otelgrpc's TagRPC creating the client span before this handler's
// HandleRPC extracts attributes from it).
func TestProtoTraceAttributesExtractor_ClientStatsHandler(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	const fullMethod = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"
	extractor := bb_grpc.NewProtoTraceAttributesExtractor(map[string]*configuration.TracingMethodConfiguration{
		fullMethod: {
			AttributesFromFirstRequestMessage:  []string{"instance_name"},
			AttributesFromFirstResponseMessage: []string{"cache_capabilities.digest_functions"},
		},
	}, mock.NewMockErrorLogger(gomock.NewController(t)))

	// Simulate the ordering used by grpc-go: stats handlers are
	// combined in registration order, with the context threaded
	// through. otelgrpc's handler must run first so the client span is
	// already present when our handler runs.
	otelHandler := otelgrpc.NewClientHandler(otelgrpc.WithTracerProvider(tp))
	ourHandler := extractor.NewClientStatsHandler()
	tagRPC := func(ctx context.Context, method string) context.Context {
		info := &stats.RPCTagInfo{FullMethodName: method}
		ctx = otelHandler.TagRPC(ctx, info)
		return ourHandler.TagRPC(ctx, info)
	}
	handleRPC := func(ctx context.Context, rs stats.RPCStats) {
		otelHandler.HandleRPC(ctx, rs)
		ourHandler.HandleRPC(ctx, rs)
	}

	t.Run("AttributesAttachedToClientSpan", func(t *testing.T) {
		ctx := tagRPC(context.Background(), fullMethod)
		handleRPC(ctx, &stats.OutPayload{
			Client:  true,
			Payload: &remoteexecution.GetCapabilitiesRequest{InstanceName: "default-scheduler"},
		})
		handleRPC(ctx, &stats.InPayload{
			Client: true,
			Payload: &remoteexecution.ServerCapabilities{
				CacheCapabilities: &remoteexecution.CacheCapabilities{
					DigestFunctions: []remoteexecution.DigestFunction_Value{
						remoteexecution.DigestFunction_SHA256,
					},
				},
			},
		})
		handleRPC(ctx, &stats.End{Client: true, EndTime: time.Now()})

		spans := exporter.GetSpans()
		require.Len(t, spans, 1)
		require.Equal(t, trace.SpanKindClient, spans[0].SpanKind)
		attrs := spanAttributesMap(spans[0].Attributes)
		require.Equal(t, "default-scheduler", attrs["request.instance_name"].AsString())
		require.Equal(t, []string{"SHA256"}, attrs["response.cache_capabilities.digest_functions"].AsStringSlice())
		exporter.Reset()
	})

	t.Run("UnknownMethodIsNoOp", func(t *testing.T) {
		// A method without a tracing configuration must not
		// attach any attributes. The otelgrpc client span is
		// still created, but carries only otelgrpc's own
		// attributes.
		ctx := tagRPC(context.Background(), "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult")
		handleRPC(ctx, &stats.OutPayload{
			Client:  true,
			Payload: &remoteexecution.UpdateActionResultRequest{InstanceName: "ignored"},
		})
		handleRPC(ctx, &stats.End{Client: true, EndTime: time.Now()})

		spans := exporter.GetSpans()
		require.Len(t, spans, 1)
		for k := range spanAttributesMap(spans[0].Attributes) {
			require.NotContains(t, string(k), "request.")
			require.NotContains(t, string(k), "response.")
		}
		exporter.Reset()
	})
}

// TestProtoTraceAttributesExtractor_ClientStatsHandlerEndToEnd performs
// a real gRPC RPC over an in-memory connection whose client is wired the
// same way as pkg/grpc/base_client_factory.go (otelgrpc's client stats
// handler followed by the extractor's client stats handler), running
// under a parent span. It proves that extracted attributes land on the
// RPC's own client span, and never on the caller's parent span (which
// was the regression: with the old client interceptor the client span did
// not exist yet, so attributes were either dropped or attached to the
// parent span instead).
func TestProtoTraceAttributesExtractor_ClientStatsHandlerEndToEnd(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	// gRPC server backed by an in-memory listener. It does not need
	// any tracing instrumentation, as this test only verifies
	// client-side attribute extraction.
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	healthServer := health.NewServer()
	healthServer.SetServingStatus("myservice", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, healthServer)
	go func() { _ = srv.Serve(lis) }()
	defer srv.GracefulStop()

	const checkMethod = "/grpc.health.v1.Health/Check"
	extractor := bb_grpc.NewProtoTraceAttributesExtractor(map[string]*configuration.TracingMethodConfiguration{
		checkMethod: {
			AttributesFromFirstRequestMessage:  []string{"service"},
			AttributesFromFirstResponseMessage: []string{"status"},
		},
	}, mock.NewMockErrorLogger(gomock.NewController(t)))

	// Client wired exactly like pkg/grpc/base_client_factory.go:
	// otelgrpc.NewClientHandler() first, the extractor's handler second.
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithTracerProvider(tp))),
		grpc.WithStatsHandler(extractor.NewClientStatsHandler()),
	)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Run the RPC under a parent span to prove that extracted
	// attributes do not leak onto the parent span.
	ctx, parentSpan := tp.Tracer("test").Start(ctx, "parent-span")
	resp, err := grpc_health_v1.NewHealthClient(conn).Check(
		ctx, &grpc_health_v1.HealthCheckRequest{Service: "myservice"},
	)
	require.NoError(t, err)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.Status)
	parentSpan.End()

	spans := exporter.GetSpans()
	var clientSpan, parent *tracetest.SpanStub
	for i := range spans {
		switch spans[i].SpanKind {
		case trace.SpanKindClient:
			clientSpan = &spans[i]
		case trace.SpanKindInternal:
			parent = &spans[i]
		}
	}
	// The client span must carry the extracted payload attributes.
	require.NotNil(t, clientSpan, "client span not exported")
	require.Contains(t, clientSpan.Name, "Health/Check")
	clientAttrs := spanAttributesMap(clientSpan.Attributes)
	require.Equal(t, "myservice", clientAttrs["request.service"].AsString())
	require.Equal(t, "SERVING", clientAttrs["response.status"].AsString())
	// The parent span must not be polluted with per-RPC payload
	// attributes (the original regression).
	require.NotNil(t, parent, "parent span not exported")
	for k := range spanAttributesMap(parent.Attributes) {
		require.NotContains(t, string(k), "request.")
		require.NotContains(t, string(k), "response.")
	}
}
