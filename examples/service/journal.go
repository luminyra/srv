package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/luminyra/errs"
	journalv1 "github.com/luminyra/srv/examples/service/journal/v1"
	"github.com/luminyra/trans"
	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

type journal struct {
	logger *slog.Logger
	mu     sync.RWMutex
	lines  []string
	down   bool
}

func (j *journal) Check(ctx context.Context) error {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.down {
		return journalUnavailable()
	}
	return ctx.Err()
}

func (j *journal) setDown(down bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.down = down
}

func (j *journal) Close() error {
	j.mu.Lock()
	j.lines = nil
	j.down = true
	j.mu.Unlock()
	j.logger.Info("shared journal closed")
	return nil
}

func (j *journal) append(text string) (*journalv1.Entry, error) {
	text = strings.TrimSpace(text)
	if len(text) == 0 || len(text) > 256 {
		return nil, journalError(
			codes.InvalidArgument,
			reasonEntryTextInvalid,
			"text must contain 1 to 256 bytes",
			"append entry outside journal text limits",
			slog.Int("text_bytes", len(text)),
		)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.down {
		return nil, journalUnavailable()
	}
	if len(j.lines) == 256 {
		return nil, journalError(
			codes.ResourceExhausted,
			reasonJournalFull,
			"journal is full",
			"journal entry capacity reached",
			slog.Int("entry_count", len(j.lines)),
		)
	}
	j.lines = append(j.lines, text)
	return &journalv1.Entry{Id: strconv.Itoa(len(j.lines)), Text: text}, nil
}

func (j *journal) snapshot() ([]string, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.down {
		return nil, journalUnavailable()
	}
	return slices.Clone(j.lines), nil
}

type journalRPC struct {
	journalv1.UnimplementedJournalServiceServer
	store *journal
}

func (r *journalRPC) Get(_ context.Context, req *journalv1.GetRequest) (*journalv1.Entry, error) {
	id, err := strconv.Atoi(req.GetId())
	if err != nil || id < 1 {
		return nil, journalError(
			codes.InvalidArgument,
			reasonEntryIDInvalid,
			"id must be a positive integer",
			"invalid journal entry ID",
			slog.String("entry_id", req.GetId()),
		)
	}
	lines, err := r.store.snapshot()
	if err != nil {
		return nil, err
	}
	if id > len(lines) {
		return nil, journalError(
			codes.NotFound,
			reasonEntryNotFound,
			"entry not found",
			"journal lookup outside stored entries",
			slog.Int("entry_id", id),
		)
	}
	return &journalv1.Entry{Id: strconv.Itoa(id), Text: lines[id-1]}, nil
}

func (r *journalRPC) Replay(req *journalv1.ReplayRequest, stream grpc.ServerStreamingServer[journalv1.Entry]) error {
	return r.replay(req, stream.Send)
}

func (r *journalRPC) replay(req *journalv1.ReplayRequest, send func(*journalv1.Entry) error) error {
	var after int
	if raw := req.GetAfter(); raw != "" {
		var err error
		after, err = strconv.Atoi(raw)
		if err != nil || after < 0 {
			return journalError(codes.InvalidArgument, reasonReplayCursorInvalid, "after must be a nonnegative integer", "invalid journal replay cursor", slog.String("cursor", raw))
		}
	}
	lines, err := r.store.snapshot()
	if err != nil {
		return err
	}
	for i := after; i < len(lines); i++ {
		if err := send(&journalv1.Entry{Id: strconv.Itoa(i + 1), Text: lines[i]}); err != nil {
			return err
		}
	}
	return nil
}

func (r *journalRPC) Append(stream grpc.ClientStreamingServer[journalv1.AppendRequest, journalv1.AppendResponse]) error {
	var count int32
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&journalv1.AppendResponse{Count: count})
		}
		if err != nil {
			return err
		}
		if _, err := r.store.append(req.GetText()); err != nil {
			return err
		}
		count++
	}
}

func (r *journalRPC) Session(stream grpc.BidiStreamingServer[journalv1.AppendRequest, journalv1.Entry]) error {
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		entry, err := r.store.append(req.GetText())
		if err != nil {
			return err
		}
		if err := stream.Send(entry); err != nil {
			return err
		}
	}
}

func (*journalRPC) Upload(stream grpc.ClientStreamingServer[httpbody.HttpBody, journalv1.UploadResponse]) error {
	const maxBytes = 1 << 20
	var total int
	for {
		part, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&journalv1.UploadResponse{Bytes: int32(total)})
		}
		if err != nil {
			return err
		}
		if len(part.GetData()) > maxBytes-total {
			return journalError(
				codes.ResourceExhausted,
				reasonAttachmentTooLarge,
				"attachment exceeds 1 MiB",
				"journal attachment upload too large",
				slog.Int("limit_bytes", maxBytes),
			)
		}
		total += len(part.GetData())
	}
}

func (r *journalRPC) Export(req *journalv1.ReplayRequest, stream grpc.ServerStreamingServer[httpbody.HttpBody]) error {
	return r.replay(req, func(entry *journalv1.Entry) error {
		return stream.Send(&httpbody.HttpBody{
			ContentType: "text/plain; charset=utf-8",
			Data:        fmt.Appendf(nil, "%s\t%s\n", entry.GetId(), entry.GetText()),
		})
	})
}

const journalDomain = "journal.luminyra.dev"

// Business reasons are declared once, so an invalid name fails at startup.
var (
	reasonAttachmentTooLarge     = trans.Reason(journalDomain, "ATTACHMENT_TOO_LARGE")
	reasonDependencyStateInvalid = trans.Reason(journalDomain, "DEPENDENCY_STATE_INVALID")
	reasonEntryIDInvalid         = trans.Reason(journalDomain, "ENTRY_ID_INVALID")
	reasonEntryNotFound          = trans.Reason(journalDomain, "ENTRY_NOT_FOUND")
	reasonEntryTextInvalid       = trans.Reason(journalDomain, "ENTRY_TEXT_INVALID")
	reasonJournalFull            = trans.Reason(journalDomain, "JOURNAL_FULL")
	reasonJournalOffline         = trans.Reason(journalDomain, "JOURNAL_OFFLINE")
	reasonReplayCursorInvalid    = trans.Reason(journalDomain, "REPLAY_CURSOR_INVALID")
)

func journalError(code codes.Code, reason slog.Attr, public, diagnostic string, attrs ...slog.Attr) error {
	return errs.New(diagnostic, append([]slog.Attr{
		trans.Status(code), errs.Public.Attr(public), reason,
	}, attrs...)...)
}

func journalUnavailable() error {
	return journalError(codes.Unavailable, reasonJournalOffline, "journal is offline", "journal backing store is marked down")
}
