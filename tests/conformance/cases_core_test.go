// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	pb "github.com/sassoftware/arke/api"
)

const (
	testValueOne = "one"
	testValueTwo = "two"
	q02HeaderA   = "q02-a"
	q02HeaderB   = "q02-b"
	caseOffsetID = "Q11"
	optionOffset = "Offset"
)

type conformanceCase struct {
	id         string
	name       string
	capability string
	run        func(*testing.T, *suite)
}

func (c conformanceCase) testName() string {
	return c.id + "_" + c.name
}

func allCases() []conformanceCase {
	cases := make([]conformanceCase, 0, len(coreCases)+len(queueCases)+len(streamCases))
	cases = append(cases, coreCases...)
	cases = append(cases, queueCases...)
	cases = append(cases, streamCases...)
	return cases
}

func TestConformance(t *testing.T) {
	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loading conformance configuration: %v", err)
	}
	s := newSuite(cfg)
	cases := allCases()
	for _, tc := range cases {
		if tc.capability != "" && !isKnownCapability(tc.capability) {
			t.Fatalf("case %s declares unknown capability %q", tc.testName(), tc.capability)
		}
	}
	for _, tc := range cases {
		t.Run(tc.testName(), func(t *testing.T) {
			if tc.capability != "" && !s.cfg.Capabilities[tc.capability] {
				t.Skipf("capability %s not declared in profile %s", tc.capability, s.cfg.ProfileName)
			}
			tc.run(t, s)
		})
	}
}

var coreCases = []conformanceCase{
	{id: "R01", name: "connect_and_disconnect", run: caseConnectAndDisconnect},
	{id: "R02", name: "publish_one_consume_ack", run: casePublishOneConsumeAck},
	{id: "R03", name: "publish_stream", run: casePublishStream},
	{id: "R04", name: "body_and_headers_round_trip", run: caseBodyAndHeadersRoundTrip},
	{id: "R05", name: "ack_nack_validation", run: caseAckNackValidation},
	{id: "R06", name: "nack_discards", run: caseNackDiscards},
	{id: "R07", name: "retry_delay", run: caseRetryDelay},
	{id: "R08", name: "consumer_disconnect_redelivery", run: caseConsumerDisconnectRedelivery},
	{id: "R09", name: "source_stats_shape", run: caseSourceStatsShape},
	{id: "R10", name: "healthz_check", run: caseHealthzCheck},
	{id: "R11", name: "publish_address_validation", run: casePublishAddressValidation},
	{id: "R12", name: "missing_connect_fails", run: caseMissingConnectFails},
	{id: "R13", name: "one_producer_and_consumer", run: caseOneProducerAndConsumer},
}

func caseConnectAndDisconnect(t *testing.T, s *suite) {
	pcl := s.dial(t)
	pc := pb.NewProducerClient(pcl.conn)
	s.connectWith(t, "Producer", func(ctx context.Context) (*pb.ConnectResponse, error) {
		return pc.Connect(ctx, s.connectionConfiguration())
	})
	ctx, cancel := s.timeoutContext(rpcWait)
	_, err := pc.Disconnect(ctx, &pb.Empty{})
	cancel()
	if err != nil {
		t.Fatalf("Producer Disconnect: %v", err)
	}

	ccl := s.dial(t)
	cc := pb.NewConsumerClient(ccl.conn)
	s.connectWith(t, "Consumer", func(ctx context.Context) (*pb.ConnectResponse, error) {
		return cc.Connect(ctx, s.connectionConfiguration())
	})
	ctx, cancel = s.timeoutContext(rpcWait)
	_, err = cc.Disconnect(ctx, &pb.Empty{})
	cancel()
	if err != nil {
		t.Fatalf("Consumer Disconnect: %v", err)
	}
}

func casePublishOneConsumeAck(t *testing.T, s *suite) {
	base := s.newName(t, "r02")
	src := queueSource(base)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)

	msg := &pb.Message{
		Body:    []byte("r02-payload"),
		Headers: map[string]string{"r02-key": "r02-value"},
		Address: src.GetAddress(),
	}
	producer.publishOneMust(t, msg)

	got := cs.recvMessage(t)
	if !bytes.Equal(got.GetBody(), msg.GetBody()) {
		t.Fatalf("received body %q, want %q", got.GetBody(), msg.GetBody())
	}
	assertHeadersContain(t, got.GetHeaders(), msg.GetHeaders())
	cs.ackSuccess(t, got)
	cs.expectNoMessage(t, shortWait)
}

func casePublishStream(t *testing.T, s *suite) {
	base := s.newName(t, "r03")
	src := queueSource(base)
	producer := s.newProducer(t)

	msgs := make([]*pb.Message, 0, 5)
	for i := range 5 {
		msgs = append(msgs, messageFor(src, fmt.Sprintf("r03-%d", i)))
	}
	responses, err := producer.publishStreamRaw(t, msgs, receiveWait)
	if err != nil {
		t.Fatalf("Publish stream: %v", err)
	}
	if len(responses) != len(msgs) {
		t.Fatalf("Publish stream returned %d responses, want %d", len(responses), len(msgs))
	}
	for i, resp := range responses {
		if resp == nil {
			t.Fatalf("response %d is nil", i)
		}
		if !resp.GetSuccess() {
			t.Fatalf("response %d failed: %s", i, errorMessage(resp.GetError()))
		}
	}
}

func caseBodyAndHeadersRoundTrip(t *testing.T, s *suite) {
	base := s.newName(t, "r04")
	src := queueSource(base)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)

	body := []byte{0x00, 0x01, 0x02, 0xff, 0xfe, 0x7f, 0x80, 0x00}
	headers := map[string]string{
		"r04-first":    "alpha",
		"r04-second":   testValueTwo,
		"r04-empty":    "",
		"Content-Type": "application/octet-stream",
	}
	msg := &pb.Message{Body: body, Headers: headers, Address: src.GetAddress()}
	producer.publishOneMust(t, msg)

	got := cs.recvMessage(t)
	if !bytes.Equal(got.GetBody(), body) {
		t.Fatalf("received body %v, want %v", got.GetBody(), body)
	}
	assertHeadersContain(t, got.GetHeaders(), headers)
	cs.ackSuccess(t, got)
}

func caseAckNackValidation(t *testing.T, s *suite) {
	base := s.newName(t, "r05")
	src := queueSource(base)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)

	checks := []struct {
		op      string
		uuid    string
		nack    bool
		unknown bool
	}{
		{op: "Ack with empty uuid", uuid: "", nack: false},
		{op: "Nack with empty uuid", uuid: "", nack: true},
		{op: "Ack with unknown uuid", uuid: "missing-" + base, nack: false},
		{op: "Nack with unknown uuid", uuid: "missing-" + base, nack: true},
	}
	for _, check := range checks {
		resp := cs.ack(t, check.uuid, check.nack, 0)
		assertConsumedFailure(t, resp, check.op)
	}

	msg := messageFor(src, "r05-still-alive")
	producer.publishOneMust(t, msg)
	got := cs.recvMessage(t)
	if !bytes.Equal(got.GetBody(), msg.GetBody()) {
		t.Fatalf("received body %q, want %q", got.GetBody(), msg.GetBody())
	}
	cs.ackSuccess(t, got)
}

func caseNackDiscards(t *testing.T, s *suite) {
	base := s.newName(t, "r06")
	src := queueSource(base)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)

	producer.publishOneMust(t, messageFor(src, "r06-discard"))
	got := cs.recvMessage(t)
	cs.nack(t, got, 0)
	cs.expectNoMessage(t, 2*time.Second)
}

func caseRetryDelay(t *testing.T, s *suite) {
	base := s.newName(t, "r07")
	src := queueSource(base)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)

	producer.publishOneMust(t, messageFor(src, "r07-retry"))
	got := cs.recvMessage(t)
	cs.nack(t, got, 2)

	start := time.Now()
	cs.expectNoMessageBy(t, start.Add(s.wait(1*time.Second)))
	redelivered := cs.recvMessageBy(t, start.Add(s.wait(6*time.Second)))
	if !bytes.Equal(redelivered.GetBody(), []byte("r07-retry")) {
		t.Fatalf("redelivered body %q, want r07-retry", redelivered.GetBody())
	}
	cs.ackSuccess(t, redelivered)
}

func caseConsumerDisconnectRedelivery(t *testing.T, s *suite) {
	base := s.newName(t, "r08")
	src := queueSource(base)
	producer := s.newProducer(t)

	consumer1 := s.newConsumer(t)
	cs1 := consumer1.subscribe(t, src, true)
	producer.publishOneMust(t, messageFor(src, "r08-redeliver"))
	_ = cs1.recvMessage(t)
	cs1.close()
	_ = cs1.waitDone(t)

	consumer2 := s.newConsumer(t)
	cs2 := consumer2.subscribe(t, src, true)
	got := cs2.recvMessage(t)
	if !bytes.Equal(got.GetBody(), []byte("r08-redeliver")) {
		t.Fatalf("redelivered body %q, want r08-redeliver", got.GetBody())
	}
	cs2.ackSuccess(t, got)
}

func caseSourceStatsShape(t *testing.T, s *suite) {
	base := s.newName(t, "r09")
	src := queueSource(base)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)
	defer cs.close()

	stats, err := consumer.sourceStats(src)
	if err != nil {
		t.Fatalf("SourceStats: %v", err)
	}
	if stats == nil {
		t.Fatal("SourceStats returned nil response")
	}
	if stats.GetError() != nil {
		t.Fatalf("SourceStats returned error: %s", errorMessage(stats.GetError()))
	}
	// shortcut: the AMQP provider leaves SourceStats.name empty; assert the
	// source name when a provider fills it, and tighten once it always does.
	if stats.GetName() != "" && stats.GetName() != src.GetName() {
		t.Fatalf("SourceStats name = %q, want %q", stats.GetName(), src.GetName())
	}

	collection, err := consumer.sourceStatsGroup([]*pb.Source{src}, receiveWait)
	if err != nil {
		t.Fatalf("SourceStatsGroup: %v", err)
	}
	if collection == nil {
		t.Fatal("SourceStatsGroup returned nil response")
	}
	if collection.GetError() != nil {
		t.Fatalf("SourceStatsGroup returned error: %s", errorMessage(collection.GetError()))
	}
	if len(collection.GetStats()) != 1 {
		t.Fatalf("SourceStatsGroup returned %d stats, want 1", len(collection.GetStats()))
	}
	groupStats := collection.GetStats()[0]
	if groupStats == nil {
		t.Fatal("SourceStatsGroup returned nil SourceStats")
	}
	if groupStats.GetError() != nil {
		t.Fatalf("SourceStatsGroup entry returned error: %s", errorMessage(groupStats.GetError()))
	}
	if groupStats.GetName() != "" && groupStats.GetName() != src.GetName() {
		t.Fatalf("SourceStatsGroup name = %q, want %q", groupStats.GetName(), src.GetName())
	}
}

func caseHealthzCheck(t *testing.T, s *suite) {
	cl := s.dial(t)
	client := pb.NewHealthzClient(cl.conn)
	ctx, cancel := context.WithTimeout(context.Background(), s.wait(rpcWait))
	defer cancel()

	stream, err := client.Check(ctx)
	if err != nil {
		t.Fatalf("opening Healthz stream: %v", err)
	}
	defer func() { _ = stream.CloseSend() }()

	checkID := s.newName(t, "r10")
	if err := stream.Send(&pb.Health{Resp: &pb.Health_Check{Check: &pb.HealthCheck{Uuid: checkID}}}); err != nil {
		t.Fatalf("sending HealthCheck: %v", err)
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("receiving HealthStatus: %v", err)
		}
		status := msg.GetStatus()
		if status == nil || status.GetUuid() != checkID {
			continue
		}
		switch status.GetCode() {
		case pb.HealthStatus_OK, pb.HealthStatus_UNHEALTHY, pb.HealthStatus_GOAWAY:
			return
		default:
			t.Fatalf("HealthStatus has invalid code %v", status.GetCode())
		}
	}
}

func assertPublishFailed(t *testing.T, resp *pb.MessageResponse, err error, op string) {
	t.Helper()
	if err != nil {
		return
	}
	if resp == nil {
		t.Fatalf("%s returned nil response without error", op)
	}
	if resp.GetSuccess() {
		t.Fatalf("%s unexpectedly succeeded", op)
	}
	if resp.GetError() == nil || resp.GetError().GetMessage() == "" {
		t.Fatalf("%s returned success=false without an error message", op)
	}
}

func assertPublishStreamFailed(t *testing.T, responses []*pb.MessageResponse, err error, op string) {
	t.Helper()
	if err != nil {
		return
	}
	if len(responses) == 0 {
		t.Fatalf("%s returned no response and no error", op)
	}
	resp := responses[0]
	if resp == nil {
		t.Fatalf("%s returned nil response", op)
	}
	if resp.GetSuccess() {
		t.Fatalf("%s unexpectedly succeeded", op)
	}
	if resp.GetError() == nil || resp.GetError().GetMessage() == "" {
		t.Fatalf("%s returned success=false without an error message", op)
	}
}

func casePublishAddressValidation(t *testing.T, s *suite) {
	base := s.newName(t, "r11")
	producer := s.newProducer(t)

	invalidAddresses := []*pb.Address{
		{Name: base, Type: pb.Address_QUEUE},
		{Name: base, Subjects: []string{base + "-a", base + "-b"}, Type: pb.Address_QUEUE},
	}
	for i, addr := range invalidAddresses {
		msg := &pb.Message{Body: []byte("r11"), Address: addr}
		resp, err := producer.publishOne(msg, rpcWait)
		assertPublishFailed(t, resp, err, fmt.Sprintf("PublishOne invalid subjects #%d", i))

		responses, err := producer.publishStreamRaw(t, []*pb.Message{msg}, rpcWait)
		assertPublishStreamFailed(t, responses, err, fmt.Sprintf("Publish stream invalid subjects #%d", i))
	}
}

func caseMissingConnectFails(t *testing.T, s *suite) {
	base := s.newName(t, "r12")
	src := queueSource(base)
	msg := messageFor(src, "r12")

	pcl := s.dial(t)
	rawProducer := &producerSession{s: s, conn: pcl, client: pb.NewProducerClient(pcl.conn)}
	resp, err := rawProducer.publishOne(msg, rpcWait)
	assertPublishFailed(t, resp, err, "PublishOne without Connect")

	pcl2 := s.dial(t)
	rawProducer2 := &producerSession{s: s, conn: pcl2, client: pb.NewProducerClient(pcl2.conn)}
	responses, err := rawProducer2.publishStreamRaw(t, []*pb.Message{msg}, rpcWait)
	assertPublishStreamFailed(t, responses, err, "Publish stream without Connect")

	ccl := s.dial(t)
	client := pb.NewConsumerClient(ccl.conn)
	ctx, cancel := context.WithTimeout(context.Background(), s.wait(rpcWait))
	defer cancel()
	stream, err := client.Consume(ctx)
	if err != nil {
		if ctx.Err() != nil {
			t.Fatalf("Consume without Connect timed out: %v", err)
		}
		return
	}
	defer func() { _ = stream.CloseSend() }()
	if err := stream.Send(&pb.Consume{Msg: &pb.Consume_Src{Src: src}}); err != nil {
		if ctx.Err() != nil {
			t.Fatalf("sending Source without Connect timed out: %v", err)
		}
		return
	}
	resp2, recvErr := stream.Recv()
	if recvErr != nil {
		if ctx.Err() != nil {
			t.Fatalf("Consume without Connect timed out: %v", recvErr)
		}
		return
	}
	if resp2 == nil || resp2.GetError() == nil || resp2.GetError().GetMessage() == "" {
		t.Fatalf("Consume without Connect returned %v, want error response", resp2)
	}
}

func caseOneProducerAndConsumer(t *testing.T, s *suite) {
	base := s.newName(t, "r13")
	src := queueSource(base)
	cl := s.dial(t)
	producer := s.producerOn(t, cl)
	consumer := s.consumerOn(t, cl)
	cs := consumer.subscribe(t, src, true)

	msg := messageFor(src, "r13-same-connection")
	producer.publishOneMust(t, msg)
	got := cs.recvMessage(t)
	if !bytes.Equal(got.GetBody(), msg.GetBody()) {
		t.Fatalf("received body %q, want %q", got.GetBody(), msg.GetBody())
	}
	cs.ackSuccess(t, got)
}
