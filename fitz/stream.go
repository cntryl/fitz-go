package fitz

import (
	"context"

	"github.com/cntryl/fitz-go/internal/core/types"
	internalstream "github.com/cntryl/fitz-go/internal/domains/stream"
)

var (
	ErrStreamNotFound  = internalstream.ErrStreamNotFound
	ErrStreamConflict  = internalstream.ErrStreamConflict
	ErrStreamReadError = internalstream.ErrStreamReadError
)

type StreamFilterClauseKind = internalstream.StreamFilterClauseKind

const (
	StreamFilterEquals     = internalstream.StreamFilterEquals
	StreamFilterNotEquals  = internalstream.StreamFilterNotEquals
	StreamFilterStartsWith = internalstream.StreamFilterStartsWith
	StreamFilterAnyOf      = internalstream.StreamFilterAnyOf
)

type StreamFilterClause = internalstream.StreamFilterClause

type StreamFilterSet = internalstream.StreamFilterSet

type streamAppendConfig struct {
	discriminator *string
	metadata      []byte
}

type StreamAppendOption func(*streamAppendConfig)

// WithStreamMetadata attaches opaque metadata to one Stream record.
// A nil slice omits metadata; an empty, non-nil slice is preserved.
func WithStreamMetadata(metadata []byte) StreamAppendOption {
	return func(cfg *streamAppendConfig) {
		cfg.metadata = metadata
	}
}

func WithStreamDiscriminator(discriminator string) StreamAppendOption {
	return func(cfg *streamAppendConfig) {
		cfg.discriminator = &discriminator
	}
}

type streamReadConfig struct {
	maxBytes          *uint64
	filter            *StreamFilterSet
	cursorFingerprint *uint64
	capturedWatermark *uint64
}

type StreamReadOption func(*streamReadConfig)

func WithStreamMaxBytes(maxBytes uint64) StreamReadOption {
	return func(cfg *streamReadConfig) {
		cfg.maxBytes = &maxBytes
	}
}

func WithStreamFilter(filter StreamFilterSet) StreamReadOption {
	return func(cfg *streamReadConfig) {
		cfg.filter = &filter
	}
}

func WithStreamCursor(fingerprint, watermark uint64) StreamReadOption {
	return func(cfg *streamReadConfig) { cfg.cursorFingerprint = &fingerprint; cfg.capturedWatermark = &watermark }
}

type StreamFilteredReason = internalstream.FilteredReason

const (
	StreamFilteredReasonServerFilter = internalstream.FilteredReasonServerFilter
	StreamFilteredReasonPermission   = internalstream.FilteredReasonPermission
	StreamFilteredReasonProjection   = internalstream.FilteredReasonProjection
)

type StreamReadItemKind = internalstream.ReadItemKind

const (
	StreamReadItemEvent         = internalstream.ReadItemEvent
	StreamReadItemFiltered      = internalstream.ReadItemFiltered
	StreamReadItemFilteredRange = internalstream.ReadItemFilteredRange
)

type StreamRecord struct {
	Route        string
	Offset       uint64
	AreaOffset   *uint64
	RealmOffset  *uint64
	GlobalOffset *uint64
	Body         []byte
	Metadata     []byte
	Timestamp    uint64
}

type StreamReadItem struct {
	Route      string
	Kind       StreamReadItemKind
	Record     *StreamRecord
	Offset     uint64
	FromOffset uint64
	ToOffset   uint64
	Reason     *StreamFilteredReason
}

type StreamReadCursor struct {
	LastResourceOffset uint64
	LastAreaOffset     *uint64
	LastRealmOffset    *uint64
	LastGlobalOffset   *uint64
	CursorFingerprint  *uint64
	CapturedWatermark  *uint64
	HasMore            bool
}

type StreamReadPage struct {
	Items  []StreamReadItem
	Cursor StreamReadCursor
}

type StreamMetadata struct {
	FirstOffset    uint64
	LastOffset     uint64
	RecordCount    uint64
	MaxBatchEvents uint64
	MaxBatchBytes  uint64
	TTLSeconds     *uint64
	AreaWatermark  uint64
	RealmWatermark uint64
}

type StreamCommitMode uint8

const (
	StreamCommitBuffered StreamCommitMode = StreamCommitMode(internalstream.CommitModeBuffered)
	StreamCommitSync     StreamCommitMode = StreamCommitMode(internalstream.CommitModeSync)
)

type StreamCommitNotification struct {
	Route               string
	Event               string
	FirstResourceOffset uint64
	LastResourceOffset  uint64
	FirstAreaOffset     uint64
	LastAreaOffset      uint64
	FirstRealmOffset    uint64
	LastRealmOffset     uint64
	BatchSize           uint64
}

type StreamCommitHandler func(context.Context, StreamCommitNotification) error

type StreamSubscription struct {
	inner *internalstream.Subscription
}

// Unsubscribe stops receiving stream commit notifications.
func (s *StreamSubscription) Unsubscribe() {
	if s != nil && s.inner != nil {
		s.inner.Unsubscribe()
	}
}

func (s *StreamSubscription) Completion() <-chan error {
	if s == nil || s.inner == nil {
		return nil
	}
	return s.inner.Completion()
}

type StreamSession interface {
	Append(ctx context.Context, expectedOffset uint64, body []byte, opts ...StreamAppendOption) (offset uint64, err error)
	Commit(ctx context.Context, mode StreamCommitMode) error
	Rollback(ctx context.Context) error
}

type StreamClient interface {
	Begin(ctx context.Context, route string) (StreamSession, error)
	Read(ctx context.Context, route string, fromOffset uint64, limit uint64, opts ...StreamReadOption) (Iterator[StreamRecord], error)
	ReadPage(ctx context.Context, route string, fromOffset uint64, limit uint64, opts ...StreamReadOption) (*StreamReadPage, error)
	ReadWhenCommitted(ctx context.Context, route string, fromOffset uint64, batchSize uint64, opts ...StreamReadOption) (Iterator[[]StreamRecord], error)
	Peek(ctx context.Context, route string) (*StreamRecord, error)
	Metadata(ctx context.Context, route string) (*StreamMetadata, error)
	Subscribe(ctx context.Context, pattern string, handler StreamCommitHandler) (*StreamSubscription, error)
}

type streamClient struct {
	inner internalstream.Client
}

type streamSession struct {
	inner internalstream.StreamSession
}

type streamRecordIterator struct {
	inner   Iterator[internalstream.Record]
	current StreamRecord
}

// Begin starts a stream write session for the provided route.
func (c *streamClient) Begin(ctx context.Context, route string) (StreamSession, error) {
	session, err := c.inner.Begin(ctx, route)
	if err != nil {
		return nil, err
	}
	return &streamSession{inner: session}, nil
}

// Read returns an iterator of records starting at fromOffset.
func (c *streamClient) Read(ctx context.Context, route string, fromOffset uint64, limit uint64, opts ...StreamReadOption) (Iterator[StreamRecord], error) {
	config := applyStreamReadOptions(opts)
	iter, err := c.inner.Read(ctx, route, fromOffset, limit, config)
	if err != nil {
		return nil, err
	}
	return &streamRecordIterator{inner: iter}, nil
}

// ReadPage returns a page containing events and filtered markers.
func (c *streamClient) ReadPage(ctx context.Context, route string, fromOffset uint64, limit uint64, opts ...StreamReadOption) (*StreamReadPage, error) {
	return c.readPage(ctx, route, fromOffset, limit, applyStreamReadOptions(opts))
}

func (c *streamClient) readPage(ctx context.Context, route string, fromOffset uint64, limit uint64, config *internalstream.StreamReadOptions) (*StreamReadPage, error) {
	page, err := c.inner.ReadPage(ctx, route, fromOffset, limit, config)
	if err != nil || page == nil {
		return nil, err
	}

	items := make([]StreamReadItem, 0, len(page.Items))
	for _, item := range page.Items {
		converted := StreamReadItem{
			Route:      item.Route,
			Kind:       item.Kind,
			Offset:     item.Offset,
			FromOffset: item.FromOffset,
			ToOffset:   item.ToOffset,
			Reason:     item.Reason,
		}
		if item.Record != nil {
			converted.Record = &StreamRecord{
				Route:        item.Record.Route,
				Offset:       item.Record.Offset,
				AreaOffset:   item.Record.AreaOffset,
				RealmOffset:  item.Record.RealmOffset,
				GlobalOffset: item.Record.GlobalOffset,
				Body:         item.Record.Body,
				Metadata:     item.Record.Metadata,
				Timestamp:    item.Record.Timestamp,
			}
		}
		items = append(items, converted)
	}

	return &StreamReadPage{
		Items: items,
		Cursor: StreamReadCursor{
			LastResourceOffset: page.Cursor.LastResourceOffset,
			LastAreaOffset:     page.Cursor.LastAreaOffset,
			LastRealmOffset:    page.Cursor.LastRealmOffset,
			LastGlobalOffset:   page.Cursor.LastGlobalOffset,
			CursorFingerprint:  page.Cursor.CursorFingerprint,
			CapturedWatermark:  page.Cursor.CapturedWatermark,
			HasMore:            page.Cursor.HasMore,
		},
	}, nil
}

// ReadWhenCommitted yields non-empty record batches. Commit notifications only
// wake the loop; ReadPage remains authoritative.
func (c *streamClient) ReadWhenCommitted(ctx context.Context, route string, fromOffset uint64, batchSize uint64, opts ...StreamReadOption) (Iterator[[]StreamRecord], error) {
	if batchSize == 0 {
		batchSize = 1
	}
	offset := fromOffset
	config := applyStreamReadOptions(opts)
	return startManagedPollingIterator(ctx,
		func(helperCtx context.Context, wake func()) (func(), <-chan error, error) {
			subscription, err := c.Subscribe(helperCtx, route, func(context.Context, StreamCommitNotification) error { wake(); return nil })
			if err != nil {
				return nil, nil, err
			}
			return subscription.Unsubscribe, subscription.Completion(), nil
		},
		func(helperCtx context.Context) (managedPollResult[[]StreamRecord], error) {
			page, err := c.readPage(helperCtx, route, offset, batchSize, config)
			if err != nil || page == nil {
				return managedPollResult[[]StreamRecord]{}, err
			}
			records := streamRecordsFromPage(page)
			offset = streamNextOffset(route, offset, page.Cursor)
			// The caller's cursor applies only to the initial READ. A caught-up
			// page ends that snapshot, even on brokers that echo the old cursor.
			config.CursorFingerprint, config.CapturedWatermark = nil, nil
			if page.Cursor.HasMore && page.Cursor.CursorFingerprint != nil && page.Cursor.CapturedWatermark != nil {
				config.CursorFingerprint = page.Cursor.CursorFingerprint
				config.CapturedWatermark = page.Cursor.CapturedWatermark
			}
			return managedPollResult[[]StreamRecord]{value: records, emit: len(records) > 0, pollAgain: page.Cursor.HasMore}, nil
		})
}

func streamNextOffset(route string, currentOffset uint64, cursor StreamReadCursor) uint64 {
	scope, err := types.ClassifyStreamSelector(route)
	if err != nil {
		return currentOffset
	}
	var last *uint64
	switch scope {
	case types.StreamScopeGlobal:
		last = cursor.LastGlobalOffset
	case types.StreamScopeRealm:
		last = cursor.LastRealmOffset
	case types.StreamScopeArea:
		last = cursor.LastAreaOffset
	case types.StreamScopeResource:
		// An empty page can echo offset zero without examining any record.
		if cursor.LastAreaOffset != nil {
			last = &cursor.LastResourceOffset
		}
	}
	if last == nil {
		return currentOffset
	}
	return *last + 1
}

func streamRecordsFromPage(page *StreamReadPage) []StreamRecord {
	if page == nil {
		return nil
	}
	records := make([]StreamRecord, 0, len(page.Items))
	for _, item := range page.Items {
		if item.Kind == StreamReadItemEvent && item.Record != nil {
			records = append(records, *item.Record)
		}
	}
	return records
}

// Peek returns the latest record for the route, if present.
func (c *streamClient) Peek(ctx context.Context, route string) (*StreamRecord, error) {
	record, err := c.inner.Peek(ctx, route)
	if err != nil || record == nil {
		return nil, err
	}
	return &StreamRecord{
		Route:        record.Route,
		Offset:       record.Offset,
		AreaOffset:   record.AreaOffset,
		RealmOffset:  record.RealmOffset,
		GlobalOffset: record.GlobalOffset,
		Body:         record.Body,
		Metadata:     record.Metadata,
		Timestamp:    record.Timestamp,
	}, nil
}

// Metadata returns stream metadata for the route.
func (c *streamClient) Metadata(ctx context.Context, route string) (*StreamMetadata, error) {
	meta, err := c.inner.Metadata(ctx, route)
	if err != nil || meta == nil {
		return nil, err
	}
	return &StreamMetadata{
		FirstOffset:    meta.FirstOffset,
		LastOffset:     meta.LastOffset,
		RecordCount:    meta.RecordCount,
		MaxBatchEvents: meta.MaxBatchEvents,
		MaxBatchBytes:  meta.MaxBatchBytes,
		TTLSeconds:     meta.TTLSeconds,
		AreaWatermark:  meta.AreaWatermark,
		RealmWatermark: meta.RealmWatermark,
	}, nil
}

// Subscribe registers a commit notification handler for the route pattern.
func (c *streamClient) Subscribe(ctx context.Context, pattern string, handler StreamCommitHandler) (*StreamSubscription, error) {
	subscription, err := c.inner.Subscribe(ctx, pattern, func(ctx context.Context, notif internalstream.CommitNotification) error {
		return handler(ctx, StreamCommitNotification{
			Route:               notif.Route,
			Event:               notif.Event,
			FirstResourceOffset: notif.FirstResourceOffset,
			LastResourceOffset:  notif.LastResourceOffset,
			FirstAreaOffset:     notif.FirstAreaOffset,
			LastAreaOffset:      notif.LastAreaOffset,
			FirstRealmOffset:    notif.FirstRealmOffset,
			LastRealmOffset:     notif.LastRealmOffset,
			BatchSize:           notif.BatchSize,
		})
	})
	if err != nil {
		return nil, err
	}
	return &StreamSubscription{inner: subscription}, nil
}

// Append writes a record in the active stream session.
func (s *streamSession) Append(ctx context.Context, expectedOffset uint64, body []byte, opts ...StreamAppendOption) (offset uint64, err error) {
	cfg := &streamAppendConfig{}
	for _, option := range opts {
		option(cfg)
	}
	return s.inner.Append(ctx, expectedOffset, body, &internalstream.StreamAppendOptions{
		Discriminator: cfg.discriminator,
		Metadata:      cfg.metadata,
	})
}

func applyStreamReadOptions(options []StreamReadOption) *internalstream.StreamReadOptions {
	cfg := &streamReadConfig{}
	for _, option := range options {
		option(cfg)
	}
	return &internalstream.StreamReadOptions{MaxBytes: cfg.maxBytes, Filter: cfg.filter, CursorFingerprint: cfg.cursorFingerprint, CapturedWatermark: cfg.capturedWatermark}
}

// Commit finalizes the active stream session.
func (s *streamSession) Commit(ctx context.Context, mode StreamCommitMode) error {
	return s.inner.Commit(ctx, internalstream.CommitMode(mode))
}

// Rollback aborts the active stream session.
func (s *streamSession) Rollback(ctx context.Context) error {
	return s.inner.Rollback(ctx)
}

// Next advances to the next record.
func (it *streamRecordIterator) Next() bool {
	if !it.inner.Next() {
		return false
	}
	record := it.inner.Value()
	it.current = StreamRecord{
		Route:        record.Route,
		Offset:       record.Offset,
		AreaOffset:   record.AreaOffset,
		RealmOffset:  record.RealmOffset,
		GlobalOffset: record.GlobalOffset,
		Body:         record.Body,
		Metadata:     record.Metadata,
		Timestamp:    record.Timestamp,
	}
	return true
}

// Value returns the current record.
func (it *streamRecordIterator) Value() StreamRecord {
	return it.current
}

// Err returns the terminal iterator error, if any.
func (it *streamRecordIterator) Err() error {
	return it.inner.Err()
}

// Close releases iterator resources.
func (it *streamRecordIterator) Close() error {
	return it.inner.Close()
}
