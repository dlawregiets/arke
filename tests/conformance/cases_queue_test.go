// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"
	"time"

	pb "github.com/sassoftware/arke/api"
)

var queueCases = []conformanceCase{
	{id: "Q01", name: "declare_only_source", capability: "queue.declare-only", run: caseDeclareOnlySource},
	{id: "Q02", name: "header_filters", capability: "queue.filters", run: caseHeaderFilters},
	{id: "Q03", name: "topic_routing", capability: "queue.topic-exchange", run: caseTopicRouting},
	{id: "Q04", name: "dead_lettering", capability: "queue.dead-letter", run: caseDeadLettering},
	{id: "Q05", name: "message_ttl", capability: "queue.ttl", run: caseMessageTTL},
	{id: "Q06", name: "queue_depth", capability: "stats.message-count", run: caseQueueDepth},
	{id: "Q07", name: "consumer_count", capability: "stats.consumer-count", run: caseConsumerCount},
	{id: "Q08", name: "exclusive_source", capability: "queue.exclusive", run: caseExclusiveSource},
	{id: "Q09", name: "single_active_consumer", capability: "queue.single-active-consumer", run: caseQueueSingleActiveConsumer},
}

func pollStats(
	t *testing.T,
	s *suite,
	timeout time.Duration,
	label string,
	fetch func() (*pb.SourceStats, error),
	want func(*pb.SourceStats) bool,
) *pb.SourceStats {
	t.Helper()
	deadline := time.Now().Add(s.wait(timeout))
	var lastStats *pb.SourceStats
	var lastErr error
	for {
		stats, err := fetch()
		lastStats = stats
		lastErr = err
		if err == nil && stats != nil && stats.GetError() == nil && want(stats) {
			return stats
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: timed out; last stats=%v, last error=%v", label, lastStats, lastErr)
		}
		time.Sleep(s.wait(250 * time.Millisecond))
	}
}

func caseDeclareOnlySource(t *testing.T, s *suite) {
	base := s.newName(t, "q01")
	src := queueSource(base)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)

	cs := consumer.subscribe(t, withDeclareOnly(src), false)
	dor := cs.waitDeclareOnly(t, receiveWait)
	if !dor.GetSuccess() {
		t.Fatalf("DeclareOnly failed: %s", errorMessage(dor.GetError()))
	}

	producer.publishOneMust(t, messageFor(src, "q01-not-delivered"))
	cs.expectNoMessageOrCleanEnd(t, shortWait)
}

type filterMessage struct {
	body    string
	headers map[string]string
}

func runFilterScenario(
	t *testing.T,
	producer *producerSession,
	consumer *consumerSession,
	base string,
	matchType pb.Filter_MatchType,
	matches []*pb.Match,
	published []filterMessage,
	wantBodies []string,
) {
	t.Helper()
	addr := &pb.Address{Name: base, Subjects: []string{base}, Type: pb.Address_FILTER}
	src := &pb.Source{
		Name:          base,
		Address:       addr,
		PrefetchCount: 10,
		AutoDelete:    true,
		Filters:       []*pb.Filter{{Type: matchType, Matches: matches}},
	}
	cs := consumer.subscribe(t, src, true)

	for _, m := range published {
		producer.publishOneMust(t, &pb.Message{
			Body:    []byte(m.body),
			Headers: m.headers,
			Address: addr,
		})
	}

	got := cs.recvMessages(t, len(wantBodies))
	gotBodies := make(map[string]bool, len(got))
	for _, msg := range got {
		body := string(msg.GetBody())
		if gotBodies[body] {
			t.Fatalf("duplicate message body %q", body)
		}
		gotBodies[body] = true
		cs.ackSuccess(t, msg)
	}
	for _, want := range wantBodies {
		if !gotBodies[want] {
			t.Fatalf("missing expected body %q; got %v", want, gotBodies)
		}
	}
	cs.expectNoMessage(t, shortWait)
}

func caseHeaderFilters(t *testing.T, s *suite) {
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)

	allBase := s.newName(t, "q02")
	runFilterScenario(
		t, producer, consumer,
		allBase,
		pb.Filter_ALL,
		[]*pb.Match{
			{Name: q02HeaderA, Value: testValueOne},
			{Name: q02HeaderB, Value: testValueTwo},
		},
		[]filterMessage{
			{body: "q02-all-match", headers: map[string]string{q02HeaderA: testValueOne, q02HeaderB: testValueTwo}},
			{body: "q02-all-partial", headers: map[string]string{q02HeaderA: testValueOne}},
			{body: "q02-all-wrong", headers: map[string]string{q02HeaderA: testValueOne, q02HeaderB: "wrong"}},
			{body: "q02-all-extra", headers: map[string]string{q02HeaderA: testValueOne, q02HeaderB: testValueTwo, "q02-c": "extra"}},
		},
		[]string{"q02-all-match", "q02-all-extra"},
	)

	anyBase := s.newName(t, "q02")
	runFilterScenario(
		t, producer, consumer,
		anyBase,
		pb.Filter_ANY,
		[]*pb.Match{
			{Name: q02HeaderA, Value: testValueOne},
			{Name: q02HeaderB, Value: testValueTwo},
		},
		[]filterMessage{
			{body: "q02-any-a", headers: map[string]string{q02HeaderA: testValueOne}},
			{body: "q02-any-b", headers: map[string]string{q02HeaderB: testValueTwo}},
			{body: "q02-any-both", headers: map[string]string{q02HeaderA: testValueOne, q02HeaderB: testValueTwo}},
			{body: "q02-any-none", headers: map[string]string{"q02-c": "three"}},
		},
		[]string{"q02-any-a", "q02-any-b", "q02-any-both"},
	)
}

func caseTopicRouting(t *testing.T, s *suite) {
	base := s.newName(t, "q03")
	topicExchange := base + "-topic"
	subject := base + "-subject"
	boundExchange := base + "-bound"
	unboundExchange := base + "-unbound"

	boundAddr := &pb.Address{
		Name:          boundExchange,
		Subjects:      []string{subject},
		Type:          pb.Address_TOPIC,
		ParentAddress: &pb.Address{Name: topicExchange, Type: pb.Address_TOPIC},
	}
	boundSource := &pb.Source{
		Name:          base + "-bound-queue",
		Address:       boundAddr,
		PrefetchCount: 1,
		AutoDelete:    true,
	}
	unboundSource := &pb.Source{
		Name:          base + "-unbound-queue",
		Address:       &pb.Address{Name: unboundExchange, Subjects: []string{subject}, Type: pb.Address_TOPIC},
		PrefetchCount: 1,
		AutoDelete:    true,
	}

	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	boundStream := consumer.subscribe(t, boundSource, false)
	unboundStream := consumer.subscribe(t, unboundSource, false)
	time.Sleep(s.wait(settleWait))

	producer.publishOneMust(t, &pb.Message{
		Body:    []byte("q03-routed"),
		Address: &pb.Address{Name: topicExchange, Subjects: []string{subject}, Type: pb.Address_TOPIC},
	})

	got := boundStream.recvMessage(t)
	if !bytes.Equal(got.GetBody(), []byte("q03-routed")) {
		t.Fatalf("bound queue received body %q, want q03-routed", got.GetBody())
	}
	boundStream.ackSuccess(t, got)
	unboundStream.expectNoMessage(t, shortWait)
}

func caseDeadLettering(t *testing.T, s *suite) {
	base := s.newName(t, "q04")
	deadLetterExchange := base + "-dlx"
	deadLetterSubject := base + "-dlq-subject"

	src := queueSource(base)
	src.Options = map[string]string{
		"DeadLetterAddress": deadLetterExchange,
		"DeadLetterSubject": deadLetterSubject,
	}
	deadLetterSource := &pb.Source{
		Name:          base + ".dlq",
		Address:       &pb.Address{Name: deadLetterExchange, Subjects: []string{deadLetterSubject}, Type: pb.Address_TOPIC},
		PrefetchCount: 1,
		Type:          pb.Source_TEMPORARY,
	}

	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)
	dlq := consumer.subscribe(t, deadLetterSource, true)

	producer.publishOneMust(t, messageFor(src, "q04-dead-letter"))
	got := cs.recvMessage(t)
	if !bytes.Equal(got.GetBody(), []byte("q04-dead-letter")) {
		t.Fatalf("received body %q, want q04-dead-letter", got.GetBody())
	}
	cs.nack(t, got, 0)

	dead := dlq.recvMessage(t)
	if !bytes.Equal(dead.GetBody(), []byte("q04-dead-letter")) {
		t.Fatalf("dead-lettered body %q, want q04-dead-letter", dead.GetBody())
	}
	dlq.ackSuccess(t, dead)
}

func caseMessageTTL(t *testing.T, s *suite) {
	base := s.newName(t, "q05")
	ttl := max(time.Duration(float64(1000*time.Millisecond)*s.cfg.TimeoutScale), time.Millisecond)
	src := queueSource(base)
	src.Options = map[string]string{"MessageTTL": strconv.FormatInt(ttl.Milliseconds(), 10)}

	producer := s.newProducer(t)
	consumer := s.newConsumer(t)
	declare := consumer.subscribe(t, withDeclareOnly(src), false)
	dor := declare.waitDeclareOnly(t, receiveWait)
	if !dor.GetSuccess() {
		t.Fatalf("DeclareOnly failed: %s", errorMessage(dor.GetError()))
	}

	producer.publishOneMust(t, messageFor(src, "q05-expires"))
	time.Sleep(ttl + s.wait(1500*time.Millisecond))

	cs := consumer.subscribe(t, src, true)
	cs.expectNoMessage(t, shortWait)
}

func caseQueueDepth(t *testing.T, s *suite) {
	base := s.newName(t, "q06")
	src := queueSource(base)
	producer := s.newProducer(t)
	consumer := s.newConsumer(t)

	declare := consumer.subscribe(t, withDeclareOnly(src), false)
	dor := declare.waitDeclareOnly(t, receiveWait)
	if !dor.GetSuccess() {
		t.Fatalf("DeclareOnly failed: %s", errorMessage(dor.GetError()))
	}

	for i := range 3 {
		producer.publishOneMust(t, messageFor(src, fmt.Sprintf("q06-%d", i)))
	}

	stats := pollStats(t, s, statsWait, "Q06 message_count", func() (*pb.SourceStats, error) {
		return consumer.sourceStats(src)
	}, func(stats *pb.SourceStats) bool {
		return stats.GetMessageCount() == 3
	})
	if stats.GetMessageCount() != 3 {
		t.Fatalf("message_count = %d, want 3", stats.GetMessageCount())
	}
}

func caseConsumerCount(t *testing.T, s *suite) {
	base := s.newName(t, "q07")
	src := queueSource(base)
	consumer := s.newConsumer(t)
	cs := consumer.subscribe(t, src, true)
	defer cs.close()

	stats := pollStats(t, s, statsWait, "Q07 consumer_count", func() (*pb.SourceStats, error) {
		return consumer.sourceStats(src)
	}, func(stats *pb.SourceStats) bool {
		return stats.GetConsumerCount() >= 1
	})
	if stats.GetConsumerCount() < 1 {
		t.Fatalf("consumer_count = %d, want >= 1", stats.GetConsumerCount())
	}
}

func caseExclusiveSource(t *testing.T, s *suite) {
	base := s.newName(t, "q08")
	src := queueSource(base)
	src.Exclusive = true

	producer := s.newProducer(t)
	consumer1 := s.newConsumer(t)
	cs1 := consumer1.subscribe(t, src, true)
	consumer2 := s.newConsumer(t)
	cs2 := consumer2.subscribe(t, src, true)

	secondFailed := false
	select {
	case <-cs2.done:
		secondFailed = true
	case <-cs2.errResp:
		secondFailed = true
	default:
	}

	producer.publishOneMust(t, messageFor(src, "q08-exclusive"))
	got := cs1.recvMessage(t)
	if !bytes.Equal(got.GetBody(), []byte("q08-exclusive")) {
		t.Fatalf("first consumer received body %q, want q08-exclusive", got.GetBody())
	}
	cs1.ackSuccess(t, got)

	if secondFailed {
		return
	}
	timer := time.NewTimer(s.wait(shortWait))
	defer timer.Stop()
	select {
	case msg := <-cs2.msgs:
		t.Fatalf("second consumer received message %q on an exclusive source", msg.GetBody())
	case <-cs2.done:
		return
	case <-cs2.errResp:
		return
	case <-timer.C:
		return
	}
}

func caseQueueSingleActiveConsumer(t *testing.T, s *suite) {
	base := s.newName(t, "q09")
	src := queueSource(base)
	src.SingleActiveConsumer = true
	src.PrefetchCount = 10

	producer := s.newProducer(t)
	consumer1 := s.newConsumer(t)
	cs1 := consumer1.subscribe(t, src, false)
	consumer2 := s.newConsumer(t)
	cs2 := consumer2.subscribe(t, src, false)
	time.Sleep(s.wait(settleWait))

	const total = 3
	for i := range total {
		producer.publishOneMust(t, messageFor(src, fmt.Sprintf("q09-%d", i)))
	}

	active := collectSingleActiveMessages(t, s, cs1, cs2, "Q09", total, receiveWait)

	activeStream := cs1
	remainingStream := cs2
	if active == "consumer2" {
		activeStream = cs2
		remainingStream = cs1
	}
	activeStream.close()
	_ = activeStream.waitDone(t)
	time.Sleep(s.wait(settleWait))

	producer.publishOneMust(t, messageFor(src, "q09-after-promotion"))
	got := remainingStream.recvMessage(t)
	if !bytes.Equal(got.GetBody(), []byte("q09-after-promotion")) {
		t.Fatalf("promoted consumer received body %q, want q09-after-promotion", got.GetBody())
	}
	remainingStream.ackSuccess(t, got)
}
