package server

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/productiveanas/netpulse/internal/ingest"
	"github.com/productiveanas/netpulse/internal/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"
)

const (
	// JSONCodecName registers a deterministic JSON codec over real HTTP/2 gRPC transport.
	JSONCodecName = "json"
	// MethodIngestBatch matches proto/telemetry.proto TelemetryService.IngestBatch.
	MethodIngestBatch = "/netpulse.v1.TelemetryService/IngestBatch"
	// MethodHealthCheck matches proto/telemetry.proto TelemetryService.HealthCheck.
	MethodHealthCheck = "/netpulse.v1.TelemetryService/HealthCheck"
)

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (jsonCodec) Name() string                    { return JSONCodecName }

func init() {
	encoding.RegisterCodec(jsonCodec{})
}

// TelemetryServiceServer matches proto/telemetry.proto.
type TelemetryServiceServer interface {
	IngestBatch(context.Context, *model.IngestBatch) (*model.IngestResponse, error)
	HealthCheck(context.Context, *struct{}) (*model.HealthResponse, error)
}

type grpcHandler struct {
	pipe *ingest.Pipeline
}

func (h *grpcHandler) IngestBatch(ctx context.Context, req *model.IngestBatch) (*model.IngestResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request body is required")
	}
	resp, err := h.pipe.Enqueue(ctx, req)
	if err != nil {
		if errors.Is(err, ingest.ErrQueueFull) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		if errors.Is(err, ingest.ErrShuttingDown) {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &resp, nil
}

func (h *grpcHandler) HealthCheck(_ context.Context, _ *struct{}) (*model.HealthResponse, error) {
	res := h.pipe.Health()
	return &res, nil
}

var telemetryServiceDesc = grpc.ServiceDesc{
	ServiceName: "netpulse.v1.TelemetryService",
	HandlerType: (*TelemetryServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "IngestBatch",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(model.IngestBatch)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(TelemetryServiceServer).IngestBatch(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: MethodIngestBatch}
				return interceptor(ctx, in, info, func(c context.Context, req any) (any, error) {
					return srv.(TelemetryServiceServer).IngestBatch(c, req.(*model.IngestBatch))
				})
			},
		},
		{
			MethodName: "HealthCheck",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(struct{})
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(TelemetryServiceServer).HealthCheck(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: MethodHealthCheck}
				return interceptor(ctx, in, info, func(c context.Context, req any) (any, error) {
					return srv.(TelemetryServiceServer).HealthCheck(c, req.(*struct{}))
				})
			},
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "proto/telemetry.proto",
}

// NewGRPCServer creates a real HTTP/2 gRPC server exposing netpulse.v1.TelemetryService.
func NewGRPCServer(pipe *ingest.Pipeline) *grpc.Server {
	s := grpc.NewServer(grpc.MaxRecvMsgSize(2 << 20))
	s.RegisterService(&telemetryServiceDesc, &grpcHandler{pipe: pipe})
	return s
}
