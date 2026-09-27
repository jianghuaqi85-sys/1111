package kafka

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func TestKafkaHeaderCarrier_Roundtrip(t *testing.T) {
	// 注册 W3C TraceContext propagator
	otel.SetTextMapPropagator(propagation.TraceContext{})

	// 构造一个模拟的 trace.SpanContext
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})

	ctx := trace.ContextWithRemoteSpanContext(context.Background(), spanContext)

	// 注入到 KafkaHeaderCarrier
	var carrier KafkaHeaderCarrier
	otel.GetTextMapPropagator().Inject(ctx, &carrier)

	if carrier.Get("traceparent") == "" {
		t.Fatal("expected traceparent header to be injected, got empty")
	}

	// 从 carrier 中提取回 Context
	extractedCtx := otel.GetTextMapPropagator().Extract(context.Background(), &carrier)
	extractedSpanContext := trace.SpanContextFromContext(extractedCtx)

	if extractedSpanContext.TraceID() != traceID {
		t.Fatalf("expected TraceID %s, got %s", traceID, extractedSpanContext.TraceID())
	}
	if extractedSpanContext.SpanID() != spanID {
		t.Fatalf("expected SpanID %s, got %s", spanID, extractedSpanContext.SpanID())
	}
}
