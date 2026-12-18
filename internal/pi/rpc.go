// Package pi implements a client for pi's RPC mode: a long-lived subprocess
// speaking JSONL records over stdin/stdout.
package pi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"
)

// Options configures a pi RPC subprocess.
type Options struct {
	Binary  string
	Args    []string
	Dir     string
	Env     []string
	OnEvent func(record map[string]any)
	OnExit  func(err error)
	Logger  *slog.Logger
}

// Error is a failed RPC command response.
type Error struct {
	Command string
	Message string
}

func (e *Error) Error() string {
	if e.Command == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", e.Command, e.Message)
}

type rawResponse struct {
	Type    string          `json:"type"`
	ID      string          `json:"id"`
	Command string          `json:"command"`
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data"`
	Error   string          `json:"error"`
}

// Client is a running pi RPC subprocess.
type Client struct {
	opts Options
	log  *slog.Logger

	cmd   *exec.Cmd
	stdin io.WriteCloser
	w     *bufio.Writer

	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[string]chan rawResponse
	closed  bool
	closeErr error

	nextID atomic.Uint64
	done   chan struct{}
	once   sync.Once
}

// Start launches pi in RPC mode.
func Start(opts Options) (*Client, error) {
	if opts.Binary == "" {
		return nil, errors.New("pi binary is required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	args := make([]string, 0, len(opts.Args)+2)
	args = append(args, "--mode", "rpc")
	args = append(args, opts.Args...)
	cmd := exec.Command(opts.Binary, args...)
	cmd.Dir = opts.Dir
	if len(opts.Env) > 0 {
		cmd.Env = opts.Env
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start pi: %w", err)
	}
	c := &Client{
		opts:    opts,
		log:     opts.Logger.With("component", "pi"),
		cmd:     cmd,
		stdin:   stdin,
		w:       bufio.NewWriterSize(stdin, 64*1024),
		pending: make(map[string]chan rawResponse),
		done:    make(chan struct{}),
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		c.readStdout(stdout)
	}()
	go func() {
		defer wg.Done()
		c.readStderr(stderr)
	}()
	go func() {
		wg.Wait()
		err := cmd.Wait()
		c.finish(err)
	}()
	return c, nil
}

func (c *Client) readStdout(r io.Reader) {
	br := bufio.NewReaderSize(r, 256*1024)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			c.handleLine(bytes.TrimRight(line, "\r\n"))
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				c.log.Debug("pi stdout read error", "err", err)
			}
			return
		}
	}
}

func (c *Client) readStderr(r io.Reader) {
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			text := string(bytes.TrimRight(line, "\r\n"))
			if text != "" {
				c.log.Debug("pi stderr", "line", text)
			}
		}
		if err != nil {
			return
		}
	}
}

func (c *Client) handleLine(line []byte) {
	if len(bytes.TrimSpace(line)) == 0 {
		return
	}
	var env rawResponse
	if err := json.Unmarshal(line, &env); err != nil {
		c.log.Warn("invalid JSON from pi", "err", err, "line", truncate(string(line), 300))
		return
	}
	if env.Type == "response" {
		c.resolve(env)
		return
	}
	var event map[string]any
	if err := json.Unmarshal(line, &event); err != nil {
		c.log.Warn("invalid event JSON from pi", "err", err)
		return
	}
	if c.opts.OnEvent != nil {
		c.opts.OnEvent(event)
	}
}

func (c *Client) resolve(resp rawResponse) {
	c.mu.Lock()
	ch, ok := c.pending[resp.ID]
	if ok {
		delete(c.pending, resp.ID)
	}
	c.mu.Unlock()
	if !ok {
		c.log.Debug("pi response with no waiter", "id", resp.ID, "command", resp.Command, "success", resp.Success)
		return
	}
	select {
	case ch <- resp:
	default:
	}
}

func (c *Client) finish(err error) {
	c.once.Do(func() {
		if err == nil {
			err = errors.New("pi process exited")
		}
		c.mu.Lock()
		c.closed = true
		c.closeErr = err
		c.mu.Unlock()
		close(c.done)
		if c.opts.OnExit != nil {
			c.opts.OnExit(err)
		}
	})
}

// Done is closed when the process exits.
func (c *Client) Done() <-chan struct{} { return c.done }

// Err returns the process exit error after Done is closed.
func (c *Client) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeErr
}

// Alive reports whether the subprocess has not exited yet.
func (c *Client) Alive() bool {
	select {
	case <-c.done:
		return false
	default:
		return true
	}
}

// Pid returns the process id of the child.
func (c *Client) Pid() int {
	if c.cmd == nil || c.cmd.Process == nil {
		return 0
	}
	return c.cmd.Process.Pid
}

func (c *Client) sendPayload(payload map[string]any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	select {
	case <-c.done:
		return fmt.Errorf("pi process has exited: %v", c.Err())
	default:
	}
	if _, err := c.w.Write(data); err != nil {
		return fmt.Errorf("write to pi: %w", err)
	}
	if err := c.w.Flush(); err != nil {
		return fmt.Errorf("flush to pi: %w", err)
	}
	return nil
}

// Send writes a fire-and-forget record.
func (c *Client) Send(payload map[string]any) error {
	return c.sendPayload(payload)
}

// Call sends a command and waits for its matching response.
func (c *Client) Call(ctx context.Context, commandType string, fields map[string]any) (json.RawMessage, error) {
	id := fmt.Sprintf("go-%d", c.nextID.Add(1))
	payload := make(map[string]any, len(fields)+2)
	for k, v := range fields {
		if k == "id" || k == "type" {
			continue
		}
		payload[k] = v
	}
	payload["id"] = id
	payload["type"] = commandType

	ch := make(chan rawResponse, 1)
	c.mu.Lock()
	if c.closed {
		err := c.closeErr
		c.mu.Unlock()
		if err == nil {
			err = errors.New("pi process has exited")
		}
		return nil, err
	}
	c.pending[id] = ch
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		if cur, ok := c.pending[id]; ok && cur == ch {
			delete(c.pending, id)
		}
		c.mu.Unlock()
	}()

	if err := c.sendPayload(payload); err != nil {
		return nil, err
	}

	select {
	case resp := <-ch:
		if !resp.Success {
			msg := resp.Error
			if msg == "" {
				msg = "command failed"
			}
			return nil, &Error{Command: commandType, Message: msg}
		}
		return resp.Data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, fmt.Errorf("pi process exited: %v", c.Err())
	}
}

// Shutdown closes stdin and waits for an orderly exit, escalating to SIGTERM
// and then SIGKILL if the context expires.
func (c *Client) Shutdown(ctx context.Context) error {
	c.writeMu.Lock()
	if c.stdin != nil {
		_ = c.w.Flush()
		_ = c.stdin.Close()
		c.stdin = nil
	}
	c.writeMu.Unlock()

	select {
	case <-c.done:
		return c.Err()
	case <-ctx.Done():
	}
	if c.cmd.Process != nil {
		_ = c.cmd.Process.Signal(sigTerm())
	}
	select {
	case <-c.done:
		return c.Err()
	case <-time.After(3 * time.Second):
	}
	if c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
	}
	select {
	case <-c.done:
		return c.Err()
	case <-time.After(2 * time.Second):
		return errors.New("timed out waiting for pi to exit")
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
