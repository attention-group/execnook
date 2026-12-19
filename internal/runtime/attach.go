package runtime

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
)

// AttachOptions carries the streams of one attached container. The engine
// speaks the multiplexed raw stream protocol for containers without a TTY:
// every chunk starts with an 8-byte header whose first byte names the stream
// (1 stdout, 2 stderr) and whose last four bytes are the big-endian length.
//
// Stdin is copied into the container and the write side is half-closed when the
// reader ends, so a helper reading its request from stdin observes EOF. Stdout
// and stderr receive the demultiplexed bytes. Attach is the only place a worker
// moves file bytes into or out of a container; the helper image never mounts
// anything but the workspace.
type AttachOptions struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// OnAttached, when set, is called once the engine upgraded the connection
	// to a stream, before stdin is forwarded. A worker uses it to start the
	// container only after the stream is in place, so no output is lost.
	OnAttached func()
}

// AttachResult counts the bytes received on each output stream.
type AttachResult struct {
	StdoutBytes int64
	StderrBytes int64
}

// attachBuffer bounds one read from the engine stream. Output is forwarded in
// slices of at most this size, so a large frame does not allocate its full
// length in memory.
const attachBuffer = 32 << 10

// maxAttachErrorBody bounds the error envelope of a refused attach.
const maxAttachErrorBody = 4 << 10

// streamHeaderLen is the Docker multiplexed stream frame header: stream type,
// three padding bytes and a big-endian uint32 payload length.
const streamHeaderLen = 8

const (
	streamStdout byte = 1
	streamStderr byte = 2
)

// Attach opens a stream to a created or running container over the local unix
// socket. It does not retry: re-attaching after a partial stream could duplicate
// output that was already handed to the caller. A cancelled context closes the
// connection and returns the context error.
func (l *Lifecycle) Attach(ctx context.Context, ref string, opts AttachOptions) (AttachResult, error) {
	if strings.TrimSpace(ref) == "" {
		return AttachResult{}, configError("container", "an id or name is required")
	}
	if l.socket == "" {
		return AttachResult{}, errors.New("attach: this lifecycle has no local socket")
	}

	query := url.Values{}
	query.Set("stream", "1")
	query.Set("stdin", "1")
	query.Set("stdout", "1")
	query.Set("stderr", "1")
	path := apiPrefix + "/containers/" + url.PathEscape(ref) + "/attach?" + query.Encode()

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", l.socket)
	if err != nil {
		return AttachResult{}, fmt.Errorf("attach: engine unreachable: %w", err)
	}
	defer conn.Close()

	// Closing the connection is the only way to interrupt a blocked read, so a
	// cancelled context must not wait for the engine to send another frame.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stop:
		}
	}()

	// The upgrade is spoken by hand because the standard client cannot hand
	// over the raw connection. The request is written before the response is
	// read, so the engine never sees request bytes interleaved with stdin.
	request := "POST " + path + " HTTP/1.1\r\n" +
		"Host: docker\r\n" +
		"Content-Type: application/vnd.docker.raw-stream\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: tcp\r\n\r\n"
	if _, err := io.WriteString(conn, request); err != nil {
		if ctx.Err() != nil {
			return AttachResult{}, ctx.Err()
		}
		return AttachResult{}, fmt.Errorf("attach: cannot send the request: %w", err)
	}

	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodPost})
	if err != nil {
		if ctx.Err() != nil {
			return AttachResult{}, ctx.Err()
		}
		return AttachResult{}, fmt.Errorf("attach: cannot read the engine answer: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxAttachErrorBody))
		_ = resp.Body.Close()
		return AttachResult{}, apiError("attach", resp.StatusCode, body)
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		// A 101 response has no body to close; the connection itself is the
		// stream from here on.
	} else if resp.Body != nil {
		defer resp.Body.Close()
	}

	if opts.OnAttached != nil {
		opts.OnAttached()
	}

	// Forward stdin after the upgrade is confirmed, then half-close so the
	// container observes EOF while output still flows back.
	go func() {
		if opts.Stdin != nil {
			if _, err := io.Copy(conn, opts.Stdin); err != nil {
				_ = conn.Close()
				return
			}
		}
		if halfCloser, ok := conn.(interface{ CloseWrite() error }); ok {
			_ = halfCloser.CloseWrite()
		}
	}()

	result, err := readAttachStream(reader, opts.Stdout, opts.Stderr)
	if err != nil {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		return result, err
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	return result, nil
}

// readAttachStream demultiplexes frames from the upgraded connection until the
// engine closes it, which happens when the container's streams end.
func readAttachStream(reader *bufio.Reader, stdout, stderr io.Writer) (AttachResult, error) {
	var result AttachResult
	header := make([]byte, streamHeaderLen)
	buffer := make([]byte, attachBuffer)
	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			if errors.Is(err, io.EOF) {
				return result, nil
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return result, errors.New("attach: stream ended inside a frame header")
			}
			return result, fmt.Errorf("attach: cannot read the stream: %w", err)
		}

		size := binary.BigEndian.Uint32(header[4:8])
		if size == 0 {
			continue
		}
		stream := header[0]
		var target io.Writer
		switch stream {
		case streamStdout:
			target = stdout
			result.StdoutBytes += int64(size)
		case streamStderr:
			target = stderr
			result.StderrBytes += int64(size)
		default:
			// Unknown stream types carry no user data; drain them so the next
			// frame header stays aligned.
		}

		remaining := int64(size)
		for remaining > 0 {
			chunk := int64(len(buffer))
			if remaining < chunk {
				chunk = remaining
			}
			if _, err := io.ReadFull(reader, buffer[:chunk]); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return result, errors.New("attach: stream ended inside a frame payload")
				}
				return result, fmt.Errorf("attach: cannot read the stream: %w", err)
			}
			if target != nil {
				if _, err := target.Write(buffer[:chunk]); err != nil {
					return result, fmt.Errorf("attach: cannot deliver the stream: %w", err)
				}
			}
			remaining -= chunk
		}
	}
}
