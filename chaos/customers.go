//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Roy-Zidomi/estafet/chaos/check"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
)

// Customers order, pay and cancel. They keep trying until they get an answer, as people do.
type Customers struct {
	shop     string
	services string
	servers  []pb.ClientServiceClient
	payIn    time.Duration

	mu       sync.Mutex
	accepted *os.File
}

const patience = 200 * time.Millisecond

var web = &http.Client{Timeout: 10 * time.Second}

func connect(addresses []string) ([]pb.ClientServiceClient, error) {
	clients := make([]pb.ClientServiceClient, len(addresses))
	for i, address := range addresses {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		clients[i] = pb.NewClientServiceClient(conn)
	}
	return clients, nil
}

// Play lets one customer do everything that the plan says.
func (c *Customers) Play(ctx context.Context, start time.Time, o Order) error {
	if err := sleepUntil(ctx, start.Add(o.At)); err != nil {
		return err
	}
	if len(o.Behaviour) > 0 {
		if _, err := c.insist(ctx, http.MethodPut, c.services+"/perilaku/"+o.Number, "", o.Behaviour); err != nil {
			return err
		}
	}
	_, err := c.insist(ctx, http.MethodPost, c.shop+"/pesanan", "", map[string]any{
		"nomor": o.Number, "perjalanan": "Jakarta-Semarang", "kursi": o.Number, "telepon": "0812",
		"batasBayar": c.payIn.Milliseconds(),
	})
	if err != nil {
		return fmt.Errorf("order %s: %w", o.Number, err)
	}
	if err := c.remember(o.Number); err != nil {
		return err
	}

	ordered := time.Now()
	errs := make(chan error, len(o.Pay)+1)
	for n, after := range o.Pay {
		go func() {
			if err := sleepUntil(ctx, ordered.Add(after)); err != nil {
				errs <- err
				return
			}
			errs <- c.pay(ctx, o.Number, n)
		}()
	}
	go func() {
		if o.Cancel == 0 {
			errs <- nil
			return
		}
		if err := sleepUntil(ctx, ordered.Add(o.Cancel)); err != nil {
			errs <- err
			return
		}
		errs <- c.cancel(ctx, o.Number)
	}()
	for range cap(errs) {
		if e := <-errs; e != nil {
			err = e
		}
	}
	return err
}

// remember writes the order down. From now on Estafet must not lose it.
func (c *Customers) remember(number string) error {
	line, err := json.Marshal(check.AcceptedOrder{Number: number})
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err = c.accepted.Write(append(line, '\n'))
	return err
}

// pay pays the bill once. n tells several payments for one order apart.
func (c *Customers) pay(ctx context.Context, number string, n int) error {
	for try := 0; ; try++ {
		// The key stays the same until there is an answer. A refusal is an answer.
		key := fmt.Sprintf("pay:%s:%d:%d", number, n, try)
		code, err := c.insist(ctx, http.MethodPost, c.services+"/pembayaran/bayar", key, map[string]string{"pesanan": number})
		if err != nil || code == http.StatusOK {
			return err
		}
		// There is no bill yet. If the order is over, there will never be one.
		over, err := c.isOver(ctx, number)
		if err != nil || over {
			return err
		}
		if err := sleepUntil(ctx, time.Now().Add(patience)); err != nil {
			return err
		}
	}
}

func (c *Customers) isOver(ctx context.Context, number string) (bool, error) {
	for {
		var order struct {
			Status string `json:"status"`
		}
		code, err := call(ctx, http.MethodGet, c.shop+"/pesanan/"+number, "", nil, &order)
		if err == nil && code == http.StatusOK {
			return order.Status != "running", nil
		}
		if err := sleepUntil(ctx, time.Now().Add(patience)); err != nil {
			return false, err
		}
	}
}

func (c *Customers) cancel(ctx context.Context, number string) error {
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+apiKey)
	for try := 0; ; try++ {
		callCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		_, err := c.servers[try%len(c.servers)].CancelRun(callCtx, &pb.CancelRunRequest{
			Run: &pb.RunRef{WorkflowId: number}, Reason: "the customer has changed their mind",
		})
		stop()
		switch status.Code(err) {
		case codes.OK, codes.FailedPrecondition: // cancelled, or over already
			return nil
		case codes.Unavailable, codes.DeadlineExceeded:
		default:
			return fmt.Errorf("cancel %s: %w", number, err)
		}
		if err := sleepUntil(ctx, time.Now().Add(patience)); err != nil {
			return err
		}
	}
}

// insist repeats a request until the answer is a yes or a no. "I cannot tell right now" is neither.
func (c *Customers) insist(ctx context.Context, method, url, key string, body any) (int, error) {
	for {
		code, err := call(ctx, method, url, key, body, nil)
		if err == nil && code < http.StatusInternalServerError {
			if code >= http.StatusBadRequest && code != http.StatusConflict {
				return code, fmt.Errorf("%s %s: status %d", method, url, code)
			}
			return code, nil
		}
		if err := sleepUntil(ctx, time.Now().Add(patience)); err != nil {
			return 0, err
		}
	}
}

func call(ctx context.Context, method, url, key string, body, answer any) (int, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		reader = bytes.NewReader(data)
	}
	request, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return 0, err
	}
	request.Header.Set("Content-Type", "application/json")
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	response, err := web.Do(request)
	if err != nil {
		return 0, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, err
	}
	if answer != nil && response.StatusCode == http.StatusOK {
		if err := json.Unmarshal(data, answer); err != nil {
			return 0, err
		}
	}
	return response.StatusCode, nil
}

func sleepUntil(ctx context.Context, t time.Time) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(t)):
		return nil
	}
}
