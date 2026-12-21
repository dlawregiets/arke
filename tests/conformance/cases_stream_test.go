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

var streamCases = []conformanceCase{
	{id: "Q10", name: "stream_core", capability: "stream.core", run: caseStreamCore},
	{id: caseOffsetID, name: "offset_first", capability: "stream.offset-first", run: caseStreamOffsetFirst},
	{id: caseOffsetID, name: "offset_next", capability: "stream.offset-next", run: caseStreamOffsetNext},
	{id: caseOffsetID, name: "offset_continue", capability: "stream.offset-continue", run: caseStreamOffsetContinue},
	{id: caseOffsetID, name: "offset_integer", capability: "stream.offset-integer", run: caseStreamOffsetInteger},
	{id: "Q12", name: "consumer_group", capability: "stream.consumer-group", run: caseStreamConsumerGroup},
	{id: "Q13", name: "stream_dedup", capability: "stream.dedup", run: caseStreamDedup},
	{id: "Q14", name: "stream_source_stats", capability: "stream.source-stats", run: caseStreamSourceStats},
	{id: "Q15", name: "bad_credentials", capability: "auth.reject-bad-credentials", run: caseBadCredentials},
}

func streamSourcePrefetch(name string, prefetch int32) *pb.Source {
	src := streamSource(name)
	src.PrefetchCount = prefetch
	return src
}

// createStream starts a consumer on a fresh stream, waits for the stream to be
// declared, and closes the consumer so the stream exists before publishing.
func createStream(t *testing.T, consumer *consumerSession, base string) {
	t.Helper()
	cs := consumer.subscribe(t, streamSourcePrefetch(base, 1), true)
	cs.close()
	_ = cs.waitDone(t)
}

func publishStreamBatch(t *testing.T, producer *producerSession, src *pb.Source, prefix string, count int) {
	t.Helper()
	for i := range count {
		producer.publishOneMust(t, messageFor(src, fmt.Sprintf("%s-%d", prefix, i)))
	}
}

func caseStreamCore(t *testing.T, s *suite) {
	base := s.newName(t, "q10")
	src := streamSourcePrefetch(base, 1)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)

	msg := messageFor(src, "q10-stream-core")
	producer.publishOneMust(t, msg)
	got := cs.recvMessage(t)
	if !bytes.Equal(got.GetBody(), msg.GetBody()) {
		t.Fatalf("received body %q, want %q", got.GetBody(), msg.GetBody())
	}
	cs.ackSuccess(t, got)
}

func assertBodies(t *testing.T, msgs []*pb.Message, want []string) {
	t.Helper()
	if len(msgs) != len(want) {
		t.Fatalf("received %d messages, want %d", len(msgs), len(want))
	}
	for i, msg := range msgs {
		if string(msg.GetBody()) != want[i] {
			t.Fatalf("message %d body = %q, want %q", i, msg.GetBody(), want[i])
		}
	}
}

func ackMessages(t *testing.T, cs *consumerStream, msgs []*pb.Message) {
	t.Helper()
	for _, msg := range msgs {
		cs.ackSuccess(t, msg)
	}
}

func caseStreamOffsetFirst(t *testing.T, s *suite) {
	base := s.newName(t, "q11")
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	createStream(t, consumer, base)

	src := streamSourcePrefetch(base, 10)
	src.Options = map[string]string{optionOffset: "first"}
	publishStreamBatch(t, producer, src, "q11-first", 4)

	cs := consumer.subscribe(t, src, true)
	msgs := cs.recvMessages(t, 4)
	assertBodies(t, msgs, []string{"q11-first-0", "q11-first-1", "q11-first-2", "q11-first-3"})
	ackMessages(t, cs, msgs)
	cs.expectNoMessage(t, shortWait)
}

func caseStreamOffsetNext(t *testing.T, s *suite) {
	base := s.newName(t, "q11")
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	createStream(t, consumer, base)

	publishSrc := streamSourcePrefetch(base, 1)
	publishStreamBatch(t, producer, publishSrc, "q11-old", 3)

	src := streamSourcePrefetch(base, 10)
	src.Options = map[string]string{optionOffset: "next"}
	cs := consumer.subscribe(t, src, true)
	if len(cs.msgs) != 0 {
		t.Fatalf("offset next delivered %d pre-existing messages", len(cs.msgs))
	}

	publishStreamBatch(t, producer, publishSrc, "q11-new", 2)
	msgs := cs.recvMessages(t, 2)
	assertBodies(t, msgs, []string{"q11-new-0", "q11-new-1"})
	ackMessages(t, cs, msgs)
	cs.expectNoMessage(t, shortWait)
}

func caseStreamOffsetContinue(t *testing.T, s *suite) {
	base := s.newName(t, "q11")
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)

	src := streamSourcePrefetch(base, 1)
	first := consumer.subscribe(t, src, true)
	producer.publishOneMust(t, messageFor(src, "q11-cont-0"))

	msg0 := first.recvMessage(t)
	if string(msg0.GetBody()) != "q11-cont-0" {
		t.Fatalf("first body = %q, want q11-cont-0", msg0.GetBody())
	}
	first.ackSuccess(t, msg0)
	first.close()
	_ = first.waitDone(t)
	if err := consumer.disconnect(); err != nil {
		t.Fatalf("disconnecting first consumer: %v", err)
	}

	for i := 1; i < 4; i++ {
		producer.publishOneMust(t, messageFor(src, fmt.Sprintf("q11-cont-%d", i)))
	}

	consumer2 := s.newConsumer(t)
	contSrc := streamSourcePrefetch(base, 10)
	contSrc.Options = map[string]string{optionOffset: "continue"}
	second := consumer2.subscribe(t, contSrc, true)
	msgs := second.recvMessages(t, 3)
	assertBodies(t, msgs, []string{"q11-cont-1", "q11-cont-2", "q11-cont-3"})
	ackMessages(t, second, msgs)
	second.expectNoMessage(t, shortWait)
}

func caseStreamOffsetInteger(t *testing.T, s *suite) {
	base := s.newName(t, "q11")
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	createStream(t, consumer, base)

	src := streamSourcePrefetch(base, 10)
	src.Options = map[string]string{optionOffset: "2"}
	publishStreamBatch(t, producer, src, "q11-int", 4)

	cs := consumer.subscribe(t, src, true)
	msgs := cs.recvMessages(t, 2)
	assertBodies(t, msgs, []string{"q11-int-2", "q11-int-3"})
	ackMessages(t, cs, msgs)
	cs.expectNoMessage(t, shortWait)
}

func caseStreamConsumerGroup(t *testing.T, s *suite) {
	producer := s.newProducer(t)
	consumer1 := s.newConsumer(t)
	consumer2 := s.newConsumer(t)

	// A ConsumerGroup names the stream consumer group. With
	// single_active_consumer enabled, one group member is active until it
	// disconnects.
	// shortcut: plain RabbitMQ streams do not split messages between
	// consumers that share a name; add a split assertion when a backend
	// supports stream consumer groups.
	sacBase := s.newName(t, "q12")
	group := sacBase + "-group"
	sacSource1 := streamSourcePrefetch(sacBase, 10)
	sacSource1.SingleActiveConsumer = true
	sacSource1.Options = map[string]string{"ConsumerGroup": group}
	sacSource2 := streamSourcePrefetch(sacBase, 10)
	sacSource2.SingleActiveConsumer = true
	sacSource2.Options = map[string]string{"ConsumerGroup": group}
	sac1 := consumer1.subscribe(t, sacSource1, true)
	sac2 := consumer2.subscribe(t, sacSource2, true)

	const sacCount = 3
	for i := range sacCount {
		producer.publishOneMust(t, messageFor(sacSource1, fmt.Sprintf("q12-sac-%d", i)))
	}

	active := collectSingleActiveMessages(t, s, sac1, sac2, "Q12", sacCount, receiveWait)

	activeStream := sac1
	remainingStream := sac2
	if active == "consumer2" {
		activeStream = sac2
		remainingStream = sac1
	}
	activeStream.close()
	_ = activeStream.waitDone(t)
	time.Sleep(s.wait(settleWait))

	producer.publishOneMust(t, messageFor(sacSource1, "q12-sac-after"))
	got := remainingStream.recvMessage(t)
	if string(got.GetBody()) != "q12-sac-after" {
		t.Fatalf("promoted group consumer body = %q, want q12-sac-after", got.GetBody())
	}
	remainingStream.ackSuccess(t, got)
}

func caseStreamDedup(t *testing.T, s *suite) {
	base := s.newName(t, "q13")
	src := streamSourcePrefetch(base, 10)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)

	publisherName := base + "-publisher"
	first := &pb.Message{
		Body:          []byte("q13-first"),
		Address:       src.GetAddress(),
		PublisherName: publisherName,
		PublishId:     1,
		Confirm:       true,
	}
	producer.publishOneMust(t, first)
	producer.publishOneMust(t, first)

	second := &pb.Message{
		Body:          []byte("q13-second"),
		Address:       src.GetAddress(),
		PublisherName: publisherName,
		PublishId:     2,
		Confirm:       true,
	}
	producer.publishOneMust(t, second)

	msgs := cs.recvMessages(t, 2)
	got := map[string]bool{}
	for _, msg := range msgs {
		got[string(msg.GetBody())] = true
		cs.ackSuccess(t, msg)
	}
	if !got["q13-first"] || !got["q13-second"] {
		t.Fatalf("deduplicated delivery bodies = %v, want q13-first and q13-second", got)
	}
	cs.expectNoMessage(t, shortWait)
}

func caseStreamSourceStats(t *testing.T, s *suite) {
	base := s.newName(t, "q14")
	src := streamSourcePrefetch(base, 1)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)

	publishStreamBatch(t, producer, src, "q14", 3)

	for range 3 {
		msg := cs.recvMessage(t)
		cs.ackSuccess(t, msg)
	}

	stats := pollStats(t, s, statsWait, "Q14 stream offsets", func() (*pb.SourceStats, error) {
		return consumer.sourceStats(src)
	}, func(stats *pb.SourceStats) bool {
		return stats.GetLastOffset() == 2 && stats.GetCurrentOffset() == 2
	})
	if stats.GetLastOffset() != 2 {
		t.Fatalf("last_offset = %d, want 2", stats.GetLastOffset())
	}
	if stats.GetCurrentOffset() != 2 {
		t.Fatalf("current_offset = %d, want 2", stats.GetCurrentOffset())
	}
}

func caseBadCredentials(t *testing.T, s *suite) {
	base := s.newName(t, "q15")
	cfg := s.connectionConfiguration()
	cfg.Credentials.Password += "-wrong"

	cl := s.dial(t)
	client := pb.NewProducerClient(cl.conn)
	ctx, cancel := context.WithTimeout(context.Background(), s.wait(60*time.Second))
	defer cancel()

	// A failed Connect may arrive as a gRPC error or as success=false with an
	// error message; either is a client-visible rejection.
	resp, err := client.Connect(ctx, cfg)
	if err != nil {
		if ctx.Err() != nil {
			t.Fatalf("Connect with bad credentials timed out: %v", err)
		}
		return
	}
	if resp == nil {
		t.Fatal("Connect with bad credentials returned nil response and no error")
	}
	if resp.GetSuccess() {
		t.Fatalf("Connect with bad credentials succeeded for case %s", base)
	}
	if resp.GetError() == nil || resp.GetError().GetMessage() == "" {
		t.Fatal("Connect with bad credentials returned success=false without error message")
	}
}
