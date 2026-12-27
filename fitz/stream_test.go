package fitz

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	internalstream "github.com/cntryl/fitz-go/internal/domains/stream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestShouldUseGlobalCursorGivenFilteredGlobalSelector(t *testing.T) {
	globalOffset := uint64(17)
	cursor := StreamReadCursor{LastResourceOffset: 3, LastGlobalOffset: &globalOffset}

	for _, selector := range []string{
		"stream://*/area/resource",
		"stream://*/area/*",
		"stream://*/*/resource",
	} {
		t.Run(selector, func(t *testing.T) {
			assert.Equal(t, globalOffset+1, streamNextOffset(selector, 3, cursor))
		})
	}
}

func TestShouldKeepOffsetGivenFilteredGlobalPageWithoutProgress(t *testing.T) {
	cursor := StreamReadCursor{LastResourceOffset: 17}

	assert.Equal(t, uint64(3), streamNextOffset("stream://*/area/*", 3, cursor))
}

func TestShouldRetainOffsetGivenAnEmptyStreamPage(t *testing.T) {
	data, err := os.ReadFile("../docs/clients/spec/stream-read-conformance.json")
	require.NoError(t, err)
	var fixture struct {
		Version   int `json:"version"`
		Selectors []struct {
			Selector string `json:"selector"`
			Axis     string `json:"axis"`
		} `json:"selectors"`
		EmptyPages struct {
			Cases []struct {
				Axis               string  `json:"axis"`
				FromOffset         uint64  `json:"fromOffset"`
				NextOffset         uint64  `json:"nextOffset"`
				LastResourceOffset uint64  `json:"lastResourceOffset"`
				LastAreaOffset     *uint64 `json:"lastAreaOffset"`
				LastRealmOffset    *uint64 `json:"lastRealmOffset"`
				LastGlobalOffset   *uint64 `json:"lastGlobalOffset"`
			} `json:"cases"`
		} `json:"emptyPages"`
	}
	require.NoError(t, json.Unmarshal(data, &fixture))
	require.Equal(t, 2, fixture.Version)
	for _, selector := range fixture.Selectors {
		t.Run(selector.Selector, func(t *testing.T) {
			for _, page := range fixture.EmptyPages.Cases {
				if page.Axis == selector.Axis {
					cursor := StreamReadCursor{
						LastResourceOffset: page.LastResourceOffset,
						LastAreaOffset:     page.LastAreaOffset,
						LastRealmOffset:    page.LastRealmOffset,
						LastGlobalOffset:   page.LastGlobalOffset,
					}
					assert.Equal(t, page.NextOffset, streamNextOffset(selector.Selector, page.FromOffset, cursor))
				}
			}
		})
	}
}

func TestShouldAdvancePastTheFirstEventOrFilteredMarker(t *testing.T) {
	area := uint64(0)
	cursor := StreamReadCursor{LastResourceOffset: 0, LastAreaOffset: &area}
	assert.Equal(t, uint64(1), streamNextOffset("stream://realm/area/resource", 0, cursor))
}

type followPages struct {
	internalstream.Client

	wake  internalstream.CommitHandler
	reads chan internalstream.StreamReadOptions
}

func (f *followPages) Subscribe(_ context.Context, _ string, wake internalstream.CommitHandler) (*internalstream.Subscription, error) {
	f.wake = wake
	return &internalstream.Subscription{}, nil
}

func (f *followPages) ReadPage(ctx context.Context, _ string, _, _ uint64, options ...*internalstream.StreamReadOptions) (*internalstream.ReadPage, error) {
	select {
	case f.reads <- *options[0]:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if options[0].CursorFingerprint != nil && f.wake != nil {
		last := uint64(0)
		page := &internalstream.ReadPage{Cursor: internalstream.ReadCursor{
			LastGlobalOffset: &last, CursorFingerprint: options[0].CursorFingerprint, CapturedWatermark: options[0].CapturedWatermark,
		}}
		wake := f.wake
		f.wake = nil
		return page, wake(ctx, internalstream.CommitNotification{})
	}
	return &internalstream.ReadPage{}, nil
}

func TestShouldDropTheInitialCursorAfterTheLastPageEvenWithAnOlderBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	pages := &followPages{reads: make(chan internalstream.StreamReadOptions, 2)}
	stream := &streamClient{inner: pages}
	follow, err := stream.ReadWhenCommitted(ctx, "stream://**", 0, 1, WithStreamCursor(7, 1), WithStreamMaxBytes(100))
	require.NoError(t, err)
	defer func() { assert.NoError(t, follow.Close()) }()
	read := func() internalstream.StreamReadOptions {
		select {
		case options := <-pages.reads:
			return options
		case <-ctx.Done():
			t.Fatal("follow did not poll")
			return internalstream.StreamReadOptions{}
		}
	}
	first, second := read(), read()
	require.Equal(t, uint64(7), *first.CursorFingerprint)
	require.Equal(t, uint64(1), *first.CapturedWatermark)
	assert.Nil(t, second.CursorFingerprint)
	assert.Nil(t, second.CapturedWatermark)
	assert.Equal(t, first.MaxBytes, second.MaxBytes)
}
