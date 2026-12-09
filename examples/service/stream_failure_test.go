package main

import (
	"errors"
	"io"
	"testing"

	ordersv1 "github.com/luminyra/srv/examples/service/orders/v1"
	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/grpc"
)

type testStream[Req, Resp any] struct {
	grpc.ServerStream
	recv func() (*Req, error)
	send func(*Resp) error
}

func (s testStream[Req, Resp]) Recv() (*Req, error)        { return s.recv() }
func (s testStream[Req, Resp]) Send(r *Resp) error         { return s.send(r) }
func (s testStream[Req, Resp]) SendAndClose(r *Resp) error { return s.send(r) }

func TestOrderStreamTransportFailures(t *testing.T) {
	lost := errors.New("client disconnected")
	req := &ordersv1.CreateOrderRequest{Customer: "alice", Sku: "tea", Quantity: 1}
	rcv := func() (*ordersv1.CreateOrderRequest, error) { return nil, lost }
	store := &orderStore{}
	rpc := &orderRPC{store: store}
	if _, err := store.create(req, "PENDING"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"list send", func() error {
			return rpc.ListOrders(nil, testStream[ordersv1.ListOrdersRequest, ordersv1.Order]{send: func(*ordersv1.Order) error { return lost }})
		}},
		{"create receive", func() error {
			return rpc.CreateOrders(testStream[ordersv1.CreateOrderRequest, ordersv1.CreateOrdersResponse]{recv: rcv})
		}},
		{"session send", func() error {
			return rpc.OrderSession(testStream[ordersv1.CreateOrderRequest, ordersv1.Order]{recv: func() (*ordersv1.CreateOrderRequest, error) { return req, nil }, send: func(*ordersv1.Order) error { return lost }})
		}},
		{"label receive", func() error {
			return rpc.UploadShipmentLabel(testStream[httpbody.HttpBody, ordersv1.UploadShipmentLabelResponse]{recv: func() (*httpbody.HttpBody, error) { return nil, lost }})
		}},
	} {
		if err := tc.call(); !errors.Is(err, lost) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	for _, failAt := range []int{1, 2} {
		sent := 0
		err := rpc.ExportOrders(nil, testStream[ordersv1.ListOrdersRequest, httpbody.HttpBody]{send: func(*httpbody.HttpBody) error {
			sent++
			if sent == failAt {
				return lost
			}
			return nil
		}})
		if !errors.Is(err, lost) || sent != failAt {
			t.Fatalf("export failure on row %d: sent %d, err %v", failAt, sent, err)
		}
	}
}

func TestOrderStoreLimitsAndEmptyLabel(t *testing.T) {
	store := &orderStore{orders: make([]*ordersv1.Order, 256)}
	rpc := &orderRPC{store: store}
	req := &ordersv1.CreateOrderRequest{Customer: "alice", Sku: "tea", Quantity: 1}
	if _, err := store.create(req, "PENDING"); err == nil {
		t.Fatal("full store accepted order")
	}
	stream := testStream[httpbody.HttpBody, ordersv1.UploadShipmentLabelResponse]{recv: func() (*httpbody.HttpBody, error) { return nil, io.EOF }, send: func(label *ordersv1.UploadShipmentLabelResponse) error {
		if label.GetContentType() != "application/octet-stream" || label.GetSizeBytes() != 0 {
			t.Fatalf("empty label: %v", label)
		}
		return nil
	}}
	if err := rpc.UploadShipmentLabel(stream); err != nil {
		t.Fatal(err)
	}
	store.setDown(true)
	if _, err := store.create(req, "PENDING"); err == nil {
		t.Fatal("offline store accepted order")
	}
	if err := rpc.UploadShipmentLabel(stream); err == nil {
		t.Fatal("offline store accepted label")
	}
}
