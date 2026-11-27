package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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

const (
	loggingMethod    = "/main.Admin/Logging"
	statisticsMethod = "/main.Admin/Statistics"
)

type microservice struct {
	UnimplementedBizServer
	UnimplementedAdminServer

	acl map[string][]string

	mu      sync.Mutex
	loggers map[*logSubscription]struct{}
	stats   map[*statSubscription]struct{}
}

type logSubscription struct {
	pending []*Event
	ready   chan struct{}
}

type statSubscription struct {
	pending *Stat
}

func StartMyMicroservice(ctx context.Context, addr string, acl string) error {
	var permissions map[string][]string
	if err := json.Unmarshal([]byte(acl), &permissions); err != nil {
		return fmt.Errorf("parse ACL: %w", err)
	}
	if permissions == nil {
		return errors.New("ACL must be a JSON object")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	service := &microservice{
		acl:     permissions,
		loggers: make(map[*logSubscription]struct{}),
		stats:   make(map[*statSubscription]struct{}),
	}
	server := grpc.NewServer(grpc.UnaryInterceptor(service.unary))
	RegisterBizServer(server, service)
	RegisterAdminServer(server, service)

	cancelStop := context.AfterFunc(ctx, server.Stop)
	go func() {
		_ = server.Serve(listener)
		if cancelStop() {
			server.Stop()
		}
	}()
	return nil
}

func (s *microservice) authorize(ctx context.Context, method string) (string, error) {
	consumers := metadata.ValueFromIncomingContext(ctx, "consumer")
	if len(consumers) == 1 && consumers[0] != "" {
		consumer := consumers[0]
		serviceWildcard := method[:strings.LastIndexByte(method, '/')+1] + "*"
		for _, allowed := range s.acl[consumer] {
			if allowed == method || allowed == serviceWildcard {
				return consumer, nil
			}
		}
	}
	return "", status.Error(codes.Unauthenticated, "consumer is not allowed to call this method")
}

func (s *microservice) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	consumer, err := s.authorize(ctx, info.FullMethod)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.recordCallLocked(ctx, consumer, info.FullMethod)
	s.mu.Unlock()
	return handler(ctx, req)
}

func (s *microservice) Check(context.Context, *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}

func (s *microservice) Add(context.Context, *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}

func (s *microservice) Test(context.Context, *Nothing) (*Nothing, error) {
	return &Nothing{}, nil
}

func (s *microservice) recordCallLocked(ctx context.Context, consumer, method string) {
	for sub := range s.stats {
		sub.pending.ByConsumer[consumer]++
		sub.pending.ByMethod[method]++
	}
	if len(s.loggers) == 0 {
		return
	}

	var host string
	if client, ok := peer.FromContext(ctx); ok && client.Addr != nil {
		host = client.Addr.String()
	}
	timestamp := time.Now().Unix()
	for sub := range s.loggers {
		sub.pending = append(sub.pending, &Event{
			Timestamp: timestamp,
			Consumer:  consumer,
			Method:    method,
			Host:      host,
		})
		select {
		case sub.ready <- struct{}{}:
		default:
		}
	}
}

func (s *microservice) Logging(_ *Nothing, stream Admin_LoggingServer) error {
	ctx := stream.Context()
	consumer, err := s.authorize(ctx, loggingMethod)
	if err != nil {
		return err
	}

	sub := &logSubscription{ready: make(chan struct{}, 1)}
	s.mu.Lock()
	// The opening call is visible to subscribers that are already listening.
	s.recordCallLocked(ctx, consumer, loggingMethod)
	s.loggers[sub] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.loggers, sub)
		s.mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sub.ready:
			s.mu.Lock()
			events := sub.pending
			sub.pending = nil
			s.mu.Unlock()
			for _, event := range events {
				if err := stream.Send(event); err != nil {
					return err
				}
			}
		}
	}
}

func (s *microservice) Statistics(req *StatInterval, stream Admin_StatisticsServer) error {
	ctx := stream.Context()
	consumer, err := s.authorize(ctx, statisticsMethod)
	if err != nil {
		return err
	}
	seconds := req.GetIntervalSeconds()
	if seconds == 0 || seconds > math.MaxInt64/uint64(time.Second) {
		return status.Error(codes.InvalidArgument, "interval_seconds is outside the supported range")
	}

	sub := &statSubscription{pending: newStat()}
	s.mu.Lock()
	s.recordCallLocked(ctx, consumer, statisticsMethod)
	s.stats[sub] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.stats, sub)
		s.mu.Unlock()
	}()

	ticker := time.NewTicker(time.Duration(seconds) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case tick := <-ticker.C:
			s.mu.Lock()
			window := sub.pending
			sub.pending = newStat()
			s.mu.Unlock()

			window.Timestamp = tick.Unix()
			if err := stream.Send(window); err != nil {
				return err
			}
		}
	}
}

func newStat() *Stat {
	return &Stat{
		ByConsumer: make(map[string]uint64),
		ByMethod:   make(map[string]uint64),
	}
}
