// Command loadgen is a small closed-loop load generator for the gateway.
// It reports throughput and latency percentiles (and TTFT for streams).
//
//	go run ./cmd/loadgen -c 200 -d 30s -stream
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(float64(len(sorted)-1)*p)]
}

func main() {
	url := flag.String("url", "http://localhost:8080/v1/chat/completions", "endpoint")
	key := flag.String("key", "sk-dev-load", "gateway API key")
	model := flag.String("model", "fast", "model alias")
	conc := flag.Int("c", 50, "concurrent workers")
	dur := flag.Duration("d", 15*time.Second, "test duration")
	stream := flag.Bool("stream", false, "use streaming")
	uniq := flag.Bool("unique", true, "unique prompts (defeat the cache)")
	flag.Parse()

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *conc * 2}}
	ctx, cancel := context.WithTimeout(context.Background(), *dur)
	defer cancel()

	var (
		mu        sync.Mutex
		latencies []time.Duration
		ttfts     []time.Duration
		statuses  = map[int]int{}
		errs      atomic.Int64
		seq       atomic.Int64
		wg        sync.WaitGroup
	)
	start := time.Now()
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				prompt := "hello gateway"
				if *uniq {
					prompt = fmt.Sprintf("hello gateway %d", seq.Add(1))
				}
				body, _ := json.Marshal(map[string]any{
					"model": *model, "stream": *stream, "temperature": 0,
					"messages": []map[string]string{{"role": "user", "content": prompt}},
				})
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, *url, bytes.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+*key)
				req.Header.Set("Content-Type", "application/json")
				t0 := time.Now()
				resp, err := client.Do(req)
				if err != nil {
					if ctx.Err() == nil {
						errs.Add(1)
					}
					continue
				}
				var ttft time.Duration
				if *stream && resp.StatusCode == 200 {
					sc := bufio.NewScanner(resp.Body)
					for sc.Scan() {
						if ttft == 0 && strings.Contains(sc.Text(), `"content"`) {
							ttft = time.Since(t0)
						}
					}
				} else {
					io.Copy(io.Discard, resp.Body)
				}
				resp.Body.Close()
				lat := time.Since(t0)
				mu.Lock()
				statuses[resp.StatusCode]++
				if resp.StatusCode == 200 {
					latencies = append(latencies, lat)
					if ttft > 0 {
						ttfts = append(ttfts, ttft)
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	slices.Sort(latencies)
	slices.Sort(ttfts)
	total := 0
	for _, n := range statuses {
		total += n
	}
	fmt.Printf("duration      %s, concurrency %d, stream %v\n", elapsed.Round(time.Millisecond), *conc, *stream)
	fmt.Printf("requests      %d (%.0f req/s), transport errors %d\n", total, float64(total)/elapsed.Seconds(), errs.Load())
	fmt.Printf("status codes  %v\n", statuses)
	fmt.Printf("latency       p50 %s  p95 %s  p99 %s  max %s\n",
		pct(latencies, .5), pct(latencies, .95), pct(latencies, .99), pct(latencies, 1))
	if len(ttfts) > 0 {
		fmt.Printf("ttft          p50 %s  p95 %s  p99 %s\n", pct(ttfts, .5), pct(ttfts, .95), pct(ttfts, .99))
	}
	if statuses[200] == 0 {
		os.Exit(1)
	}
}
