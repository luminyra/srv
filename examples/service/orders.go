package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/errs"
	ordersv1 "github.com/luminyra/srv/examples/service/orders/v1"
	"github.com/luminyra/trans"
	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/grpc"
)

type orderStore struct {
	logger    *slog.Logger
	mu        sync.RWMutex
	orders    []*ordersv1.Order // Order records are immutable once stored.
	lastLabel *httpbody.HttpBody
	down      bool
}

func (s *orderStore) Check(ctx context.Context) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.down {
		return orderStoreUnavailable()
	}
	return ctx.Err()
}

func (s *orderStore) setDown(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = down
}

func (s *orderStore) Close() error {
	s.mu.Lock()
	s.orders = nil
	s.lastLabel = nil
	s.down = true
	s.mu.Unlock()
	s.logger.Info("order store closed")
	return nil
}

func (s *orderStore) create(req *ordersv1.CreateOrderRequest, status string) (*ordersv1.Order, error) {
	sku := strings.TrimSpace(req.GetSku())
	if len(sku) == 0 || len(sku) > 256 || strings.ContainsAny(sku, "\r\n\t") {
		return nil, orderError(
			trans.InvalidArgument,
			reasonOrderSKUInvalid,
			"sku must contain 1 to 256 bytes without tabs or line breaks",
			"order SKU outside length limits",
			slog.Int("sku_bytes", len(sku)),
		)
	}
	customer := strings.TrimSpace(req.GetCustomer())
	if customer == "" {
		return nil, orderError(trans.InvalidArgument, reasonOrderCustomerInvalid, "customer is required", "empty order customer")
	}
	if req.GetQuantity() <= 0 {
		return nil, orderError(trans.InvalidArgument, reasonOrderQuantityInvalid, "quantity must be positive", "nonpositive order quantity")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return nil, orderStoreUnavailable()
	}
	if len(s.orders) == 256 {
		return nil, orderError(
			trans.ResourceExhausted,
			reasonOrderStoreFull,
			"order store is full",
			"order capacity reached",
			slog.Int("order_count", len(s.orders)),
		)
	}
	order := &ordersv1.Order{
		Id: strconv.Itoa(len(s.orders) + 1), Customer: customer, Sku: sku, Quantity: req.GetQuantity(), Status: status,
	}
	s.orders = append(s.orders, order)
	return order, nil
}

func (s *orderStore) snapshot() ([]*ordersv1.Order, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.down {
		return nil, orderStoreUnavailable()
	}
	return slices.Clone(s.orders), nil
}

// logPending samples the number of orders awaiting payment until shutdown.
func (s *orderStore) logPending(ctx context.Context) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			orders, err := s.snapshot()
			if err != nil {
				continue
			}
			pending := 0
			for _, order := range orders {
				if order.Status == "PENDING" {
					pending++
				}
			}
			s.logger.DebugContext(ctx, "pending orders", "count", pending)
		}
	}
}

type orderRPC struct {
	ordersv1.UnimplementedOrderServiceServer
	store *orderStore
}

func (r *orderRPC) GetOrder(_ context.Context, req *ordersv1.GetOrderRequest) (*ordersv1.Order, error) {
	id, err := strconv.Atoi(req.GetId())
	if err != nil || id < 1 {
		return nil, orderError(
			trans.InvalidArgument,
			reasonOrderIDInvalid,
			"id must be a positive integer",
			"invalid order ID",
			slog.String("order_id", req.GetId()),
		)
	}
	orders, err := r.store.snapshot()
	if err != nil {
		return nil, err
	}
	if id > len(orders) {
		return nil, orderError(
			trans.NotFound,
			reasonOrderNotFound,
			"order not found",
			"order lookup outside stored orders",
			slog.Int("order_id", id),
		)
	}
	return orders[id-1], nil
}

func (r *orderRPC) ListOrders(req *ordersv1.ListOrdersRequest, stream grpc.ServerStreamingServer[ordersv1.Order]) error {
	orders, err := r.list(req)
	if err != nil {
		return err
	}
	for _, order := range orders {
		if err := stream.Send(order); err != nil {
			return err
		}
	}
	return nil
}

func (r *orderRPC) list(req *ordersv1.ListOrdersRequest) ([]*ordersv1.Order, error) {
	var after int
	if raw := req.GetAfter(); raw != "" {
		var err error
		after, err = strconv.Atoi(raw)
		if err != nil || after < 0 {
			return nil, orderError(trans.InvalidArgument, reasonOrderCursorInvalid, "after must be a nonnegative integer", "invalid order cursor", slog.String("cursor", raw))
		}
	}
	orders, err := r.store.snapshot()
	if err != nil {
		return nil, err
	}
	return orders[min(after, len(orders)):], nil
}

func (r *orderRPC) CreateOrders(stream grpc.ClientStreamingServer[ordersv1.CreateOrderRequest, ordersv1.CreateOrdersResponse]) error {
	var count int32
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&ordersv1.CreateOrdersResponse{Count: count})
		}
		if err != nil {
			return err
		}
		if _, err := r.store.create(req, "PENDING"); err != nil {
			return err
		}
		count++
	}
}

func (r *orderRPC) OrderSession(stream grpc.BidiStreamingServer[ordersv1.CreateOrderRequest, ordersv1.Order]) error {
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		order, err := r.store.create(req, "PENDING")
		if err != nil {
			return err
		}
		if err := stream.Send(order); err != nil {
			return err
		}
	}
}

func (r *orderRPC) UploadShipmentLabel(stream grpc.ClientStreamingServer[httpbody.HttpBody, ordersv1.UploadShipmentLabelResponse]) error {
	const maxBytes = 1 << 20
	label := &httpbody.HttpBody{}
	for {
		part, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if len(part.GetData()) > maxBytes-len(label.Data) {
			return orderError(
				trans.ResourceExhausted,
				reasonShipmentLabelTooLarge,
				"shipment label exceeds 1 MiB",
				"shipment label upload too large",
				slog.Int("limit_bytes", maxBytes),
			)
		}
		if label.ContentType == "" {
			label.ContentType = part.GetContentType()
		}
		label.Data = append(label.Data, part.GetData()...)
	}

	if label.ContentType == "" {
		label.ContentType = "application/octet-stream"
	}
	r.store.mu.Lock()
	if r.store.down {
		r.store.mu.Unlock()
		return orderStoreUnavailable()
	}
	r.store.lastLabel = label
	r.store.mu.Unlock()
	return stream.SendAndClose(&ordersv1.UploadShipmentLabelResponse{
		ContentType: label.ContentType,
		SizeBytes:   int32(len(label.Data)),
	})
}

func (r *orderRPC) ExportOrders(req *ordersv1.ListOrdersRequest, stream grpc.ServerStreamingServer[httpbody.HttpBody]) error {
	orders, err := r.list(req)
	if err != nil {
		return err
	}
	sendRow := func(fields ...string) error {
		var row bytes.Buffer
		w := csv.NewWriter(&row)
		if err := w.Write(fields); err != nil {
			return err
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return err
		}
		// Use CRLF between records while preserving line breaks inside quoted fields.
		row.Truncate(row.Len() - 1)
		row.WriteString("\r\n")
		return stream.Send(&httpbody.HttpBody{ContentType: "text/csv; charset=utf-8", Data: row.Bytes()})
	}
	if err := sendRow("id", "customer", "sku", "quantity", "status"); err != nil {
		return err
	}
	for _, order := range orders {
		if err := sendRow(order.Id, order.Customer, order.Sku, strconv.Itoa(int(order.Quantity)), order.Status); err != nil {
			return err
		}
	}
	return nil
}

const orderDomain = "orders.example.com"

// Business reasons are declared once, so an invalid name fails at startup.
var (
	reasonShipmentLabelTooLarge  = trans.Reason(orderDomain, "SHIPMENT_LABEL_TOO_LARGE")
	reasonDependencyStateInvalid = trans.Reason(orderDomain, "DEPENDENCY_STATE_INVALID")
	reasonOrderIDInvalid         = trans.Reason(orderDomain, "ORDER_ID_INVALID")
	reasonOrderNotFound          = trans.Reason(orderDomain, "ORDER_NOT_FOUND")
	reasonOrderCustomerInvalid   = trans.Reason(orderDomain, "ORDER_CUSTOMER_INVALID")
	reasonOrderQuantityInvalid   = trans.Reason(orderDomain, "ORDER_QUANTITY_INVALID")
	reasonOrderSKUInvalid        = trans.Reason(orderDomain, "ORDER_SKU_INVALID")
	reasonOrderStoreFull         = trans.Reason(orderDomain, "ORDER_STORE_FULL")
	reasonOrderStoreOffline      = trans.Reason(orderDomain, "ORDER_STORE_OFFLINE")
	reasonOrderCursorInvalid     = trans.Reason(orderDomain, "ORDER_CURSOR_INVALID")
)

func orderError(code trans.Code, reason slog.Attr, public, diagnostic string, attrs ...slog.Attr) error {
	return errs.New(diagnostic, append([]slog.Attr{
		trans.Status(code), errs.Public.Attr(public), reason,
	}, attrs...)...)
}

func orderStoreUnavailable() error {
	return orderError(trans.Unavailable, reasonOrderStoreOffline, "order store is offline", "order store is marked down")
}
