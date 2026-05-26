package main

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"time"
)

func main() {
	httpClient := &http.Client{Timeout: 3 * time.Second}
	resp, err := httpClient.Get("http://127.0.0.1:5300/health")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		fmt.Fprintf(os.Stderr, "unexpected health status: %s\n", resp.Status)
		os.Exit(1)
	}

	// Also verify AMQP port 5672 is accepting connections before reporting healthy.
	conn, err := net.DialTimeout("tcp", "127.0.0.1:5672", 3*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "AMQP port 5672 not ready: %v\n", err)
		os.Exit(1)
	}
	conn.Close()
}
