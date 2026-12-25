package telemetry_test

import (
	"context"
	"encoding/hex"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/Roy-Zidomi/estafet/server/api"
	"github.com/Roy-Zidomi/estafet/server/engine"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
	"github.com/Roy-Zidomi/estafet/server/internal/testdb"
	"github.com/Roy-Zidomi/estafet/server/telemetry"
)

// receiver is a minimal OpenTelemetry collector.
type receiver struct {
	collector.UnimplementedTraceServiceServer
	mu     sync.Mutex
	traces map[string]string // name of the span: trace id
}

func (r *receiver) Export(_ context.Context, req *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, resource := range req.ResourceSpans {
		for _, scope := range resource.ScopeSpans {
			for _, span := range scope.Spans {
				r.traces[span.Name] = hex.EncodeToString(span.TraceId)
			}
		}
	}
	return &collector.ExportTraceServiceResponse{}, nil
}

func serve(t *testing.T, server *grpc.Server) (address string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func TestTheTraceOfTheCallerReachesTheCollectorAndTheWorker(t *testing.T) {
	received := &receiver{traces: map[string]string{}}
	collectorServer := grpc.NewServer()
	collector.RegisterTraceServiceServer(collectorServer, received)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://"+serve(t, collectorServer))
	stop, err := telemetry.Start(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	server := api.New(engine.New(testdb.New(t), engine.Config{}), api.NewHub(),
		api.Config{APIKeys: []string{"key"}, PollTimeout: time.Second}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	conn, err := grpc.NewClient(serve(t, server.GRPC()), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	const traceID = "0af7651916cd43dd8448eb211c80319c"
	ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer key")
	traced := metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+traceID+"-b7ad6b7169203331-01")
	if _, err := pb.NewClientServiceClient(conn).StartRun(traced, &pb.StartRunRequest{
		WorkflowId: "a", WorkflowType: "t", TaskQueue: "q",
	}); err != nil {
		t.Fatal(err)
	}
	poll, err := pb.NewWorkerServiceClient(conn).PollWorkflowTask(ctx, &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "w"})
	if err != nil {
		t.Fatal(err)
	}
	// version - trace id - id of the server's own span - flags
	if got := poll.Task.TraceContext; len(got) != 55 || got[3:35] != traceID || got[36:52] == "b7ad6b7169203331" {
		t.Errorf("the worker got the trace context %q", got)
	}

	if err := stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	received.mu.Lock()
	defer received.mu.Unlock()
	if got := received.traces["estafet.v1.ClientService/StartRun"]; got != traceID {
		t.Errorf("the collector received %v", received.traces)
	}
	if _, found := received.traces["estafet.v1.WorkerService/PollWorkflowTask"]; found {
		t.Error("long polls must not be traced")
	}
}
