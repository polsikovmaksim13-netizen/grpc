package main

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type statSubscriber struct {
	mu         sync.Mutex
	stream     Admin_StatisticsServer
	interval   time.Duration
	byMethod   map[string]uint64
	byConsumer map[string]uint64
}
type microservice struct {
	UnimplementedBizServer
	UnimplementedAdminServer
	acl             map[string][]string
	logSubscribers  map[int]chan *Event
	mu              sync.RWMutex
	statSubscribers map[int]*statSubscriber
	nextStatID      int
	nextLogID       int
}

func StartMyMicroservice(ctx context.Context, addr string, aclJSON string) error {
	acl := make(map[string][]string)
	if err := json.Unmarshal([]byte(aclJSON), &acl); err != nil {
		return err
	}

	svc := &microservice{
		acl:             acl,
		logSubscribers:  make(map[int]chan *Event),
		statSubscribers: make(map[int]*statSubscriber),
	}

	server := grpc.NewServer(grpc.UnaryInterceptor(svc.unaryInterceptor),
		grpc.StreamInterceptor(svc.streamInterceptor),
	)
	RegisterBizServer(server, svc)
	RegisterAdminServer(server, svc)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		server.Stop()
	}()

	go server.Serve(lis)
	return nil
}

func (m *microservice) Check(ctx context.Context, in *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}
func (m *microservice) Add(ctx context.Context, in *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}
func (m *microservice) Test(ctx context.Context, in *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}
func (m *microservice) checkACL(ctx context.Context, method string) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "no metadata")
	}
	values := md.Get("consumer")
	if len(values) == 0 {
		return "", status.Error(codes.Unauthenticated, "no consumer")
	}
	consumer := values[0]

	rules, ok := m.acl[consumer]
	if !ok {
		return "", status.Error(codes.Unauthenticated, "unknown consumer")
	}
	for _, rule := range rules {
		if strings.HasSuffix(rule, "/*") {
			prefix := strings.TrimSuffix(rule, "*")
			if strings.HasPrefix(method, prefix) {
				return consumer, nil
			}
		}
		if rule == method {
			return consumer, nil
		}
	}
	return "", status.Error(codes.Unauthenticated, "access denied")
}
func (m *microservice) unaryInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	consumer, err := m.checkACL(ctx, info.FullMethod)
	if err != nil {
		return nil, err
	}
	host := ""
	if p, ok := peer.FromContext(ctx); ok {
		host = p.Addr.String()
	}
	evt := &Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer,
		Method:    info.FullMethod,
		Host:      host,
	}
	m.publishEvent(evt)
	m.updateStat(info.FullMethod, consumer)
	return handler(ctx, req)
}

func (m *microservice) streamInterceptor(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	consumer, err := m.checkACL(ss.Context(), info.FullMethod)
	if err != nil {
		return err
	}

	host := ""
	if p, ok := peer.FromContext(ss.Context()); ok {
		host = p.Addr.String()
	}
	evt := &Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer,
		Method:    info.FullMethod,
		Host:      host,
	}
	m.publishEvent(evt)
	m.updateStat(info.FullMethod, consumer)

	return handler(srv, ss)
}

func (m *microservice) Logging(_ *Nothing, stream Admin_LoggingServer) error {
	ch := make(chan *Event, 100)

	m.mu.Lock()
	id := m.nextLogID
	m.nextLogID++
	m.logSubscribers[id] = ch
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.logSubscribers, id)
		m.mu.Unlock()
		close(ch)
	}()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case evt, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(evt); err != nil {
				return err
			}
		}
	}
}

func (m *microservice) Statistics(in *StatInterval, stream Admin_StatisticsServer) error {
	sub := &statSubscriber{
		interval:   time.Duration(in.IntervalSeconds) * time.Second,
		byMethod:   make(map[string]uint64),
		byConsumer: make(map[string]uint64),
		stream:     stream,
	}

	m.mu.Lock()
	id := m.nextStatID
	m.nextStatID++
	m.statSubscribers[id] = sub
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.statSubscribers, id)
		m.mu.Unlock()
	}()

	tiker := time.NewTicker(sub.interval)
	defer tiker.Stop()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case <-tiker.C:
			sub.mu.Lock()
			stat := &Stat{
				Timestamp:  time.Now().Unix(),
				ByMethod:   sub.byMethod,
				ByConsumer: sub.byConsumer,
			}
			sub.byMethod = make(map[string]uint64)
			sub.byConsumer = make(map[string]uint64)
			sub.mu.Unlock()

			if err := stream.Send(stat); err != nil {
				return err
			}
		}
	}
}

func (m *microservice) updateStat(method, consumer string) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, sub := range m.statSubscribers {
		sub.mu.Lock()
		sub.byMethod[method]++
		sub.byConsumer[consumer]++
		sub.mu.Unlock()
	}
}

func (m *microservice) publishEvent(evt *Event) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, ch := range m.logSubscribers {
		ch <- evt
	}
}
