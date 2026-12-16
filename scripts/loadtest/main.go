// Command loadtest runs only in the isolated Compose capacity project.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/taosdata/driver-go/v3/taosRestful"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func ramp(maximum int, steps ...int) []int {
	var out []int
	for _, step := range steps {
		if step >= maximum {
			break
		}
		out = append(out, step)
	}
	if maximum > 0 {
		out = append(out, maximum)
	}
	return out
}

func run() error {
	n := flag.Int("devices", 100, "maximum simultaneous MQTT clients (1..10000)")
	seconds := flag.Int("seconds", 10, "duration per rate step in seconds (1..60)")
	telemetry := flag.Int("telemetry", 100, "maximum telemetry per second (0..10000)")
	commands := flag.Int("commands", 10, "maximum command submissions per second (0..1000)")
	api := flag.Int("api", 50, "maximum concurrent status readers (0..1000)")
	mixed := flag.Duration("mixed", 0, "run telemetry, commands and reads together at fixed rates for this duration (10s..24h), instead of ramps")
	sweep := flag.Bool("sweep", false, "send and verify one reading from every device at 100/s before rate tests")
	reconnect := flag.Bool("reconnect", false, "disconnect and reconnect all clients after the load steps")
	flag.Parse()
	if flag.NArg() != 0 || *mixed < 0 || *mixed > 24*time.Hour || *mixed > 0 && (*mixed < 10*time.Second || *mixed%time.Second != 0 || *telemetry == 0 || *commands == 0 || *api == 0) || *n < 1 || *n > 10000 || *seconds < 1 || *seconds > 60 || *telemetry < 0 || *telemetry > 10000 || *commands < 0 || *commands > 1000 || *api < 0 || *api > 1000 {
		return fmt.Errorf("invalid capacity options, see -help")
	}
	if os.Getenv("IOT_E2E") != "1" || os.Getenv("POSTGRES_DSN") != "postgres://iot:e2e@postgres:5432/iot?sslmode=disable" {
		return fmt.Errorf("use scripts/test-capacity.sh with the disposable Compose database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute+*mixed)
	defer cancel()
	pg, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		return err
	}
	defer pg.Close()
	td, err := sql.Open("taosRestful", os.Getenv("TDENGINE_DSN"))
	if err != nil {
		return err
	}
	defer td.Close()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 1000
	tr.MaxIdleConns = 1000
	f := fleet{pg: pg, td: td, http: &http.Client{Timeout: 6 * time.Second, Transport: tr}}
	defer f.http.CloseIdleConnections()
	defer f.disconnect()
	if err = f.seed(ctx, *n); err != nil {
		return err
	}
	for _, target := range ramp(*n, 100, 500, 1000, 5000, 10000) {
		if err = f.attach(ctx, target, 8); err != nil {
			return err
		}
	}
	if *sweep {
		rate := min(100, *n)
		stop, err := f.stream(ctx, stage{label: "fleet", rate: rate, count: *n})
		if err != nil {
			return err
		}
		if stop {
			return fmt.Errorf("fleet sweep exceeded the latency or rate budget")
		}
	}
	if *mixed > 0 {
		if err := f.mixed(ctx, *mixed, *telemetry, *commands, *api); err != nil {
			return err
		}
	} else {
		for _, phase := range []struct {
			command bool
			rates   []int
		}{
			{false, ramp(*telemetry, 50, 100, 250, 500, 1000, 2500, 5000, 10000)},
			{true, ramp(*commands, 10, 50, 100, 200, 500, 1000)},
		} {
			if len(phase.rates) == 0 {
				continue
			}
			fmt.Println("warmup")
			if _, err := f.stream(ctx, stage{command: phase.command, rate: 1, count: 1, label: "warmup"}); err != nil {
				return err
			}
			for _, rate := range phase.rates {
				stop, err := f.stream(ctx, stage{command: phase.command, rate: rate, count: rate * (*seconds), label: fmt.Sprintf("r%d", rate)})
				if err != nil {
					return err
				}
				if stop {
					fmt.Println("stop ramp: offered rate missed or completion p95 above 2s")
					break
				}
			}
		}
		for _, clients := range ramp(*api, 50, 100, 500, 1000) {
			stop, err := f.reads(ctx, clients, *seconds)
			if err != nil {
				return err
			}
			if stop {
				fmt.Println("stop API ramp: status p95 above 1s")
				break
			}
		}
	}
	if *reconnect {
		f.disconnect()
		f.meters = nil
		fmt.Println("reconnect")
		if err = f.attach(ctx, *n, 32); err != nil {
			return err
		}
	}
	if f.live() != *n || f.failures.Load() != 0 {
		return fmt.Errorf("unexpected device loss or ack error")
	}
	fmt.Printf("verified online=%d duplicate_deliveries=%d\n", f.live(), f.duplicates.Load())
	return nil
}

func (f *fleet) reads(ctx context.Context, clients, seconds int) (bool, error) {
	var wg sync.WaitGroup
	results := make([][]time.Duration, clients)
	failures := make([]error, clients)
	start := time.Now()
	end := start.Add(time.Duration(seconds) * time.Second)
	for i := range clients {
		wg.Go(func() {
			for j := i; time.Now().Before(end) && ctx.Err() == nil; j++ {
				t := time.Now()
				if _, err := f.request(ctx, f.meters[j%len(f.meters)], false); err != nil {
					failures[i] = err
					return
				}
				results[i] = append(results[i], time.Since(t))
			}
		})
	}
	wg.Wait()
	var times []time.Duration
	var failed int
	var first error
	for i := range clients {
		times = append(times, results[i]...)
		if failures[i] != nil {
			failed++
			if first == nil {
				first = failures[i]
			}
		}
	}
	fmt.Printf("status clients=%d successes_per_second=%.1f errors=%d\n", clients, float64(len(times))/time.Since(start).Seconds(), failed)
	report("status", clients, times)
	if first != nil {
		return false, first
	}
	if len(times) == 0 {
		return false, fmt.Errorf("no status requests completed")
	}
	return quantile(times, 95) > 1000, ctx.Err()
}

// Bound request bookkeeping even on day-long runs. Verify each window before
// scheduling the next; report elapsed wall time including verification pauses.
func (f *fleet) mixed(ctx context.Context, duration time.Duration, telemetry, commands, api int) error {
	started := time.Now()
	for offset := 0; offset < int(duration.Seconds()); {
		seconds := min(30, int(duration.Seconds())-offset)
		var wg sync.WaitGroup
		var stopped [3]bool
		var errs [3]error
		for i, rate := range []int{telemetry, commands} {
			wg.Go(func() {
				stopped[i], errs[i] = f.stream(ctx, stage{command: i == 1, rate: rate, count: seconds * rate, label: fmt.Sprintf("mix%d", offset), offset: (rate * offset) % len(f.meters)})
			})
		}
		wg.Go(func() { stopped[2], errs[2] = f.reads(ctx, api, seconds) })
		wg.Wait()
		offset += seconds
		fmt.Printf("mixed active_s=%d wall_s=%.1f\n", offset, time.Since(started).Seconds())
		for i, err := range errs {
			if err != nil {
				return err
			}
			if stopped[i] {
				return fmt.Errorf("mixed load exceeded rate or latency budget in phase %d", i)
			}
		}
		f.deliveries.Clear()
	}
	return nil
}
