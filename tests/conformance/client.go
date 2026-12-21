// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/sassoftware/arke/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

const (
	settleWait  = 500 * time.Millisecond
	shortWait   = 1 * time.Second
	receiveWait = 5 * time.Second
	rpcWait     = 10 * time.Second
	statsWait   = 15 * time.Second
)

type suite struct {
	cfg   Config
	runID string
}

func newSuite(cfg Config) *suite {
	runID := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().Unix())
	return &suite{cfg: cfg, runID: runID}
}

func (s *suite) wait(d time.Duration) time.Duration {
	return time.Duration(float64(d) * s.cfg.TimeoutScale)
}

func (s *suite) timeoutContext(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), s.wait(d))
}

func (s *suite) newName(t *testing.T, caseID string) string {
	t.Helper()
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("generating unique name: %v", err)
	}
	return fmt.Sprintf("arke-conf-%s-%s-%s", s.runID, strings.ToLower(caseID), hex.EncodeToString(b[:]))
}

func (s *suite) transportCredentials() (credentials.TransportCredentials, error) {
	if !s.cfg.TLS {
		return insecure.NewCredentials(), nil
	}
	tlsCfg := &tls.Config{}
	if s.cfg.CACert != "" {
		pem, err := os.ReadFile(s.cfg.CACert)
		if err != nil {
			return nil, fmt.Errorf("reading ARKE_CA_CERT: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("ARKE_CA_CERT %s has no certificates", s.cfg.CACert)
		}
		tlsCfg.RootCAs = pool
	}
	return credentials.NewTLS(tlsCfg), nil
}

type grpcConn struct {
	conn *grpc.ClientConn
}

func (s *suite) dial(t *testing.T) *grpcConn {
	t.Helper()
	creds, err := s.transportCredentials()
	if err != nil {
		t.Fatalf("preparing connection to Arke: %v", err)
	}
	conn, err := grpc.NewClient(s.cfg.Addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatalf("creating Arke client for %s: %v", s.cfg.Addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &grpcConn{conn: conn}
}

func (s *suite) connectionConfiguration() *pb.ConnectionConfiguration {
	return &pb.ConnectionConfiguration{
		Host:        s.cfg.Broker.Host,
		Port:        int32(s.cfg.Broker.Port), //nolint:gosec // validated by validateConfig
		Provider:    s.cfg.Provider,
		Credentials: &pb.Credentials{Username: s.cfg.Broker.Username, Password: s.cfg.Broker.Password},
		Tls:         s.cfg.Broker.TLS,
		AdminPort:   int32(s.cfg.Broker.AdminPort), //nolint:gosec // validated by validateConfig
	}
}

func (s *suite) connectWith(t *testing.T, label string, call func(context.Context) (*pb.ConnectResponse, error)) {
	t.Helper()
	ctx, cancel := s.timeoutContext(rpcWait)
	defer cancel()
	resp, err := call(ctx)
	if err != nil {
		t.Fatalf("%s Connect: %v", label, err)
	}
	if resp == nil {
		t.Fatalf("%s Connect returned nil response", label)
	}
	if !resp.GetSuccess() {
		t.Fatalf("%s Connect failed: %s", label, errorMessage(resp.GetError()))
	}
}

func errorMessage(err *pb.Error) string {
	if err == nil {
		return "<no error>"
	}
	if msg := err.GetMessage(); msg != "" {
		return msg
	}
	return fmt.Sprintf("error code %d", err.GetCode())
}

func requireSuccess(t *testing.T, resp *pb.MessageResponse, err error, op string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
	if resp == nil {
		t.Fatalf("%s returned nil response", op)
	}
	if !resp.GetSuccess() {
		t.Fatalf("%s failed: %s", op, errorMessage(resp.GetError()))
	}
}

// Extra headers added by Arke or the broker are allowed; each published
// header must come back unchanged.
func assertHeadersContain(t *testing.T, got, want map[string]string) {
	t.Helper()
	for key, wantVal := range want {
		gotVal, ok := got[key]
		if !ok {
			t.Fatalf("header %q missing from received headers %v", key, got)
		}
		if gotVal != wantVal {
			t.Fatalf("header %q = %q, want %q", key, gotVal, wantVal)
		}
	}
}

func queueSource(name string) *pb.Source {
	return &pb.Source{
		Name:          name,
		Address:       &pb.Address{Name: name, Subjects: []string{name}, Type: pb.Address_QUEUE},
		PrefetchCount: 1,
		AutoDelete:    true,
	}
}

func streamSource(name string) *pb.Source {
	return &pb.Source{
		Name:          name,
		Address:       &pb.Address{Name: name, Subjects: []string{name}, Type: pb.Address_STREAM},
		PrefetchCount: 1,
		Type:          pb.Source_STREAM,
	}
}

func withDeclareOnly(src *pb.Source) *pb.Source {
	c := proto.Clone(src).(*pb.Source)
	c.DeclareOnly = true
	return c
}

func messageFor(src *pb.Source, body string) *pb.Message {
	return &pb.Message{Body: []byte(body), Address: src.GetAddress()}
}

type producerSession struct {
	s      *suite
	conn   *grpcConn
	client pb.ProducerClient
}

func (s *suite) newProducer(t *testing.T) *producerSession {
	t.Helper()
	return s.producerOn(t, s.dial(t))
}

func (s *suite) producerOn(t *testing.T, conn *grpcConn) *producerSession {
	t.Helper()
	client := pb.NewProducerClient(conn.conn)
	s.connectWith(t, "Producer", func(ctx context.Context) (*pb.ConnectResponse, error) {
		return client.Connect(ctx, s.connectionConfiguration())
	})
	p := &producerSession{s: s, conn: conn, client: client}
	t.Cleanup(func() { _ = p.disconnect() })
	return p
}

func (p *producerSession) disconnect() error {
	ctx, cancel := p.s.timeoutContext(rpcWait)
	defer cancel()
	_, err := p.client.Disconnect(ctx, &pb.Empty{})
	return err
}

func (p *producerSession) publishOne(msg *pb.Message, timeout time.Duration) (*pb.MessageResponse, error) {
	ctx, cancel := p.s.timeoutContext(timeout)
	defer cancel()
	return p.client.PublishOne(ctx, msg)
}

func (p *producerSession) publishOneMust(t *testing.T, msg *pb.Message) {
	t.Helper()
	resp, err := p.publishOne(msg, rpcWait)
	requireSuccess(t, resp, err, "PublishOne")
}

// publishStreamRaw sends all messages, closes the send side, and collects
// responses until the server ends the stream.
func (p *producerSession) publishStreamRaw(t *testing.T, msgs []*pb.Message, timeout time.Duration) ([]*pb.MessageResponse, error) {
	t.Helper()
	ctx, cancel := p.s.timeoutContext(timeout)
	defer cancel()

	stream, err := p.client.Publish(ctx)
	if err != nil {
		return nil, err
	}
	for _, msg := range msgs {
		if err := stream.Send(msg); err != nil {
			return nil, err
		}
	}
	if err := stream.CloseSend(); err != nil {
		return nil, err
	}

	var responses []*pb.MessageResponse
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return responses, nil
		}
		if err != nil {
			return responses, err
		}
		if resp != nil {
			responses = append(responses, resp)
		}
	}
}

type consumerSession struct {
	s      *suite
	conn   *grpcConn
	client pb.ConsumerClient
}

func (s *suite) newConsumer(t *testing.T) *consumerSession {
	t.Helper()
	return s.consumerOn(t, s.dial(t))
}

func (s *suite) consumerOn(t *testing.T, conn *grpcConn) *consumerSession {
	t.Helper()
	client := pb.NewConsumerClient(conn.conn)
	s.connectWith(t, "Consumer", func(ctx context.Context) (*pb.ConnectResponse, error) {
		return client.Connect(ctx, s.connectionConfiguration())
	})
	c := &consumerSession{s: s, conn: conn, client: client}
	t.Cleanup(func() { _ = c.disconnect() })
	return c
}

func (c *consumerSession) disconnect() error {
	ctx, cancel := c.s.timeoutContext(rpcWait)
	defer cancel()
	_, err := c.client.Disconnect(ctx, &pb.Empty{})
	return err
}

func (c *consumerSession) subscribe(t *testing.T, source *pb.Source, settle bool) *consumerStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := c.client.Consume(ctx)
	if err != nil {
		cancel()
		t.Fatalf("opening Consume stream: %v", err)
	}
	cs := newConsumerStream(c.s, ctx, cancel, stream)
	t.Cleanup(cs.close)
	if err := cs.send(&pb.Consume{Msg: &pb.Consume_Src{Src: source}}); err != nil {
		t.Fatalf("sending Source: %v", err)
	}
	if settle {
		// There is no explicit "subscription ready" message in the API. Give
		// the broker time to finish declaring and binding the source.
		time.Sleep(c.s.wait(settleWait))
	}
	return cs
}

func (c *consumerSession) sourceStats(src *pb.Source) (*pb.SourceStats, error) {
	ctx, cancel := c.s.timeoutContext(receiveWait)
	defer cancel()
	return c.client.SourceStats(ctx, src)
}

func (c *consumerSession) sourceStatsGroup(sources []*pb.Source, timeout time.Duration) (*pb.SourceStatsCollection, error) {
	ctx, cancel := c.s.timeoutContext(timeout)
	defer cancel()
	return c.client.SourceStatsGroup(ctx, &pb.Sources{Sources: sources})
}

type consumerStream struct {
	s      *suite
	stream pb.Consumer_ConsumeClient
	ctx    context.Context
	cancel context.CancelFunc
	sendMu sync.Mutex

	msgs        chan *pb.Message
	consumed    chan *pb.MessageConsumedResponse
	declareOnly chan *pb.DeclareOnlyResponse
	errResp     chan *pb.Error

	done    chan struct{}
	mu      sync.Mutex
	termErr error
	once    sync.Once
}

func newConsumerStream(s *suite, ctx context.Context, cancel context.CancelFunc, stream pb.Consumer_ConsumeClient) *consumerStream {
	cs := &consumerStream{
		s:           s,
		stream:      stream,
		ctx:         ctx,
		cancel:      cancel,
		msgs:        make(chan *pb.Message, 256),
		consumed:    make(chan *pb.MessageConsumedResponse, 64),
		declareOnly: make(chan *pb.DeclareOnlyResponse, 8),
		errResp:     make(chan *pb.Error, 16),
		done:        make(chan struct{}),
	}
	go cs.readLoop()
	return cs
}

func (cs *consumerStream) readLoop() {
	var termErr error
	defer func() {
		cs.mu.Lock()
		cs.termErr = termErr
		cs.mu.Unlock()
		close(cs.done)
	}()

	for {
		resp, err := cs.stream.Recv()
		if err != nil {
			termErr = err
			return
		}
		if resp == nil {
			continue
		}
		switch {
		case resp.GetMsg() != nil:
			select {
			case cs.msgs <- resp.GetMsg():
			case <-cs.ctx.Done():
				termErr = cs.ctx.Err()
				return
			}
		case resp.GetConsumedResponse() != nil:
			select {
			case cs.consumed <- resp.GetConsumedResponse():
			case <-cs.ctx.Done():
				termErr = cs.ctx.Err()
				return
			}
		case resp.GetDeclareOnlyResponse() != nil:
			select {
			case cs.declareOnly <- resp.GetDeclareOnlyResponse():
			case <-cs.ctx.Done():
				termErr = cs.ctx.Err()
				return
			}
		case resp.GetError() != nil:
			select {
			case cs.errResp <- resp.GetError():
			case <-cs.ctx.Done():
				termErr = cs.ctx.Err()
				return
			}
		}
	}
}

func (cs *consumerStream) close() {
	cs.once.Do(func() {
		cs.cancel()
		_ = cs.stream.CloseSend()
	})
}

func (cs *consumerStream) streamErr() error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.termErr
}

func (cs *consumerStream) waitDone(t *testing.T) error {
	t.Helper()
	timer := time.NewTimer(cs.s.wait(receiveWait))
	defer timer.Stop()
	select {
	case <-cs.done:
		return cs.streamErr()
	case <-timer.C:
		t.Fatalf("timed out waiting for consume stream to end")
		return nil
	}
}

func (cs *consumerStream) send(msg *pb.Consume) error {
	cs.sendMu.Lock()
	defer cs.sendMu.Unlock()
	return cs.stream.Send(msg)
}

func (cs *consumerStream) sendAck(uuid string, nack bool, requeueDelay int32) error {
	return cs.send(&pb.Consume{Msg: &pb.Consume_Ack{Ack: &pb.MessageConsumed{
		Uuid: uuid, Nack: nack, RequeueDelay: requeueDelay,
	}}})
}

func (cs *consumerStream) waitDeclareOnly(t *testing.T, timeout time.Duration) *pb.DeclareOnlyResponse {
	t.Helper()
	timer := time.NewTimer(cs.s.wait(timeout))
	defer timer.Stop()
	select {
	case resp := <-cs.declareOnly:
		if resp == nil {
			t.Fatalf("received nil DeclareOnlyResponse")
		}
		return resp
	case <-cs.done:
		t.Fatalf("consume stream ended while waiting for DeclareOnlyResponse: %v", cs.streamErr())
	case <-timer.C:
		t.Fatalf("timed out waiting for DeclareOnlyResponse")
	}
	return nil
}

func (cs *consumerStream) recvMessage(t *testing.T) *pb.Message {
	t.Helper()
	return cs.recvMessageBy(t, time.Now().Add(cs.s.wait(receiveWait)))
}

func (cs *consumerStream) recvMessageBy(t *testing.T, deadline time.Time) *pb.Message {
	t.Helper()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case msg := <-cs.msgs:
		if msg == nil {
			t.Fatalf("received nil message")
		}
		return msg
	case <-cs.done:
		t.Fatalf("consume stream ended before message: %v", cs.streamErr())
	case <-timer.C:
		t.Fatalf("timed out waiting for message")
	}
	return nil
}

func (cs *consumerStream) recvMessages(t *testing.T, count int) []*pb.Message {
	t.Helper()
	msgs := make([]*pb.Message, 0, count)
	deadline := time.Now().Add(cs.s.wait(receiveWait))
	for len(msgs) < count {
		msgs = append(msgs, cs.recvMessageBy(t, deadline))
	}
	return msgs
}

func (cs *consumerStream) expectNoMessage(t *testing.T, timeout time.Duration) {
	t.Helper()
	cs.expectNoMessageBy(t, time.Now().Add(cs.s.wait(timeout)))
}

func (cs *consumerStream) expectNoMessageBy(t *testing.T, deadline time.Time) {
	t.Helper()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case msg := <-cs.msgs:
		t.Fatalf("unexpected message: %q", msg.GetBody())
	case <-cs.done:
		t.Fatalf("consume stream ended while expecting no message: %v", cs.streamErr())
	case <-timer.C:
	}
}

// expectNoMessageOrCleanEnd waits for messages and accepts a clean stream end
// (EOF) delivered by a declare-only subscription.
func (cs *consumerStream) expectNoMessageOrCleanEnd(t *testing.T, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(cs.s.wait(timeout))
	defer timer.Stop()
	for {
		select {
		case msg := <-cs.msgs:
			t.Fatalf("unexpected message: %q", msg.GetBody())
		default:
		}
		select {
		case msg := <-cs.msgs:
			t.Fatalf("unexpected message: %q", msg.GetBody())
		case <-cs.done:
			select {
			case msg := <-cs.msgs:
				t.Fatalf("unexpected message: %q", msg.GetBody())
			default:
			}
			if err := cs.streamErr(); err != nil && !errors.Is(err, io.EOF) {
				t.Fatalf("declare-only consume stream failed: %v", err)
			}
			return
		case <-timer.C:
			return
		}
	}
}

func (cs *consumerStream) waitConsumedResponse(t *testing.T, timeout time.Duration) *pb.MessageConsumedResponse {
	t.Helper()
	return cs.waitConsumedResponseBy(t, time.Now().Add(cs.s.wait(timeout)))
}

func (cs *consumerStream) waitConsumedResponseBy(t *testing.T, deadline time.Time) *pb.MessageConsumedResponse {
	t.Helper()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case resp := <-cs.consumed:
		if resp == nil {
			t.Fatalf("received nil MessageConsumedResponse")
		}
		return resp
	case <-cs.done:
		t.Fatalf("consume stream ended while waiting for ack/nack response: %v", cs.streamErr())
	case <-timer.C:
		t.Fatalf("timed out waiting for ack/nack response")
	}
	return nil
}

func (cs *consumerStream) ack(t *testing.T, uuid string, nack bool, requeueDelay int32) *pb.MessageConsumedResponse {
	t.Helper()
	if err := cs.sendAck(uuid, nack, requeueDelay); err != nil {
		t.Fatalf("sending ack/nack: %v", err)
	}
	resp := cs.waitConsumedResponse(t, receiveWait)
	if resp.GetUuid() != uuid {
		t.Fatalf("ack/nack response uuid = %q, want %q", resp.GetUuid(), uuid)
	}
	return resp
}

func (cs *consumerStream) ackSuccess(t *testing.T, msg *pb.Message) {
	t.Helper()
	resp := cs.ack(t, msg.GetUuid(), false, 0)
	if !resp.GetSuccess() {
		t.Fatalf("Ack failed: %s", errorMessage(resp.GetError()))
	}
}

func (cs *consumerStream) nack(t *testing.T, msg *pb.Message, requeueDelay int32) {
	t.Helper()
	resp := cs.ack(t, msg.GetUuid(), true, requeueDelay)
	if !resp.GetSuccess() {
		t.Fatalf("Nack failed: %s", errorMessage(resp.GetError()))
	}
}

func assertConsumedFailure(t *testing.T, resp *pb.MessageConsumedResponse, op string) {
	t.Helper()
	if resp == nil {
		t.Fatalf("%s returned nil response", op)
	}
	if resp.GetSuccess() {
		t.Fatalf("%s unexpectedly succeeded", op)
	}
	if resp.GetError() == nil || resp.GetError().GetMessage() == "" {
		t.Fatalf("%s returned no error message", op)
	}
}

// collectSingleActiveMessages receives total messages from two consumers that
// should have one active member. It fails if both receive messages.
func collectSingleActiveMessages(
	t *testing.T,
	s *suite,
	cs1, cs2 *consumerStream,
	label string,
	total int,
	timeout time.Duration,
) string {
	t.Helper()
	active := ""
	seen := make(map[string]bool, total)
	received := 0
	deadline := time.Now().Add(s.wait(timeout))
	for received < total {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("%s: timed out waiting for deliveries; received %d/%d", label, received, total)
		}
		timer := time.NewTimer(remaining)
		var msg *pb.Message
		var stream *consumerStream
		var which string
		select {
		case msg = <-cs1.msgs:
			timer.Stop()
			stream, which = cs1, "consumer1"
		case msg = <-cs2.msgs:
			timer.Stop()
			stream, which = cs2, "consumer2"
		case <-cs1.done:
			timer.Stop()
			t.Fatalf("%s: consumer1 stream ended early: %v", label, cs1.streamErr())
		case <-cs2.done:
			timer.Stop()
			t.Fatalf("%s: consumer2 stream ended early: %v", label, cs2.streamErr())
		case <-timer.C:
			t.Fatalf("%s: timed out waiting for deliveries; received %d/%d", label, received, total)
		}
		if active == "" {
			active = which
		} else if active != which {
			t.Fatalf("%s: both consumers received messages; active was %s", label, active)
		}
		body := string(msg.GetBody())
		if seen[body] {
			t.Fatalf("%s: duplicate body %q", label, body)
		}
		seen[body] = true
		received++
		stream.ackSuccess(t, msg)
	}
	return active
}
