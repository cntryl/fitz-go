package main

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cntryl/fitz-go/fitz"
	"github.com/cntryl/fitz-go/internal/core/connection"
	"github.com/cntryl/fitz-go/internal/protocol"
	"github.com/cntryl/fitz-go/internal/testkit"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

func TestShouldSendFreshTokensOnInitialConnectAndReconnect(t *testing.T) {
	for _, transport := range []string{"tcp", "ws"} {
		for _, identity := range []string{"aws", "azure"} {
			t.Run(transport+"/"+identity, func(t *testing.T) {
				// Arrange
				var attempts atomic.Int32
				provider := providerDouble(t, identity, func(context.Context) (string, time.Time, error) {
					token := "next-token"
					if attempts.Add(1) == 1 {
						token = "first-token"
					}
					return token, time.Now().Add(time.Minute), nil
				})
				frames := make(chan string, 2)
				drop := make(chan struct{})
				endpoint := loopback(t, transport, frames, drop)
				reconnected := make(chan struct{}, 1)
				client := fitz.NewClient(endpoint, provider, fitz.WithReconnect(true, time.Millisecond, 2),
					fitz.WithLifecycleHandler(func(event fitz.LifecycleEvent) {
						if event.Event == "reconnect_succeeded" {
							reconnected <- struct{}{}
						}
					}))
				t.Cleanup(func() { _ = client.Close() })

				// Act
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				require.NoError(t, client.Connect(ctx))
				first := received(t, ctx, frames)
				close(drop)
				next := received(t, ctx, frames)
				received(t, ctx, reconnected)

				// Assert
				require.Equal(t, []string{"first-token", "next-token"}, []string{first, next})
			})
		}
	}
}

func TestShouldSendNoConnectWhenAcquisitionFails(t *testing.T) {
	for _, transport := range []string{"tcp", "ws"} {
		for _, identity := range []string{"aws", "azure"} {
			t.Run(transport+"/"+identity, func(t *testing.T) {
				// Arrange
				unavailable := errors.New("provider unavailable")
				provider := providerDouble(t, identity, func(context.Context) (string, time.Time, error) {
					return "", time.Time{}, unavailable
				})
				frames := make(chan string, 1)
				client := fitz.NewClient(loopback(t, transport, frames, nil), provider)
				t.Cleanup(func() { _ = client.Close() })

				// Act
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				err := client.Connect(ctx)

				// Assert
				require.ErrorIs(t, err, unavailable)
				require.Empty(t, frames)
			})
		}
	}
}

func received[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal("loopback peer did not receive the expected event")
		var zero T
		return zero
	}
}

func loopback(t *testing.T, transport string, frames chan<- string, drop <-chan struct{}) string {
	t.Helper()
	var sessions atomic.Int32
	serve := func(read func() ([]byte, error), write func([]byte) error) {
		raw, err := read()
		if err != nil {
			return
		}
		frame, err := protocol.DecodeMessage(raw)
		if err != nil || frame.MessageType != protocol.MessageTypeConnect {
			t.Error("expected broker peer to receive CONNECT")
			return
		}
		core, _, err := protocol.DecodeExtensions(frame)
		if err != nil {
			t.Errorf("decode CONNECT envelope: %v", err)
			return
		}
		jwt, _, err := connection.ReadString(core, 8)
		if err != nil {
			t.Errorf("decode CONNECT token: %v", err)
			return
		}
		frames <- jwt
		session := sessions.Add(1)
		hello := testkit.HelloPayload()
		binary.BigEndian.PutUint64(hello[14:], uint64(session))
		if write(testkit.HelloFrame(hello)) != nil {
			return
		}
		if drop != nil && session == 1 {
			select {
			case <-drop:
			case <-t.Context().Done():
			}
		} else {
			_, _ = read()
		}
	}
	if transport == "ws" {
		upgrader := websocket.Upgrader{}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			serve(func() ([]byte, error) {
				_, body, err := conn.ReadMessage()
				return body, err
			}, func(body []byte) error {
				return conn.WriteMessage(websocket.BinaryMessage, body)
			})
		}))
		t.Cleanup(server.Close)
		return "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				serve(func() ([]byte, error) {
					var length uint32
					if err := binary.Read(conn, binary.BigEndian, &length); err != nil {
						return nil, err
					}
					if length > 1<<20 {
						return nil, errors.New("unexpected frame length")
					}
					body := make([]byte, length)
					_, err := io.ReadFull(conn, body)
					return body, err
				}, func(body []byte) error {
					data := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
					_, err := conn.Write(append(data, body...))
					return err
				})
			}()
		}
	}()
	return listener.Addr().String()
}
