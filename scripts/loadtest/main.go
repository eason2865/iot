// Command loadtest runs only in the isolated Compose capacity project.
package main

import (
	"context"
	"database/sql"
	"errors"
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

const mixedWindow = 30 * time.Second

// Mixed duration counts traffic only. Allow for verification between windows
// in addition to the fixed connection, warmup and reconnect budget.
func runTimeout(mixed time.Duration) time.Duration {
	windows := (mixed + mixedWindow - 1) / mixedWindow
	return 30*time.Minute + mixed + windows*5*time.Second
}

func run() error {
	n := flag.Int("devices", 100, "maximum simultaneous MQTT clients (1..10000)")
	seconds := flag.Int("seconds", 10, "duration per rate step in seconds (1..60)")
	telemetry := flag.Int("telemetry", 100, "maximum telemetry per second (0..10000)")
	commands := flag.Int("commands", 10, "maximum command submissions per second (0..1000)")
	api := flag.Int("api", 50, "maximum concurrent status readers (0..1000)")
	readInterval := flag.Duration("api-interval", 0, "minimum interval between status queries per client in mixed mode (0 for unlimited)")
	mixed := flag.Duration("mixed", 0, "run telemetry, commands and reads together at fixed rates for this duration (10s..24h), instead of ramps")
	continuous := flag.Bool("continuous", false, "pace mixed windows without waiting for verification between them")
	soak := flag.Bool("soak", false, "record mixed rate, gateway and latency violations through the full run and fail the final result")
	sweep := flag.Bool("sweep", false, "send and verify one reading from every device at 100/s before rate tests")
	reconnect := flag.Bool("reconnect", false, "disconnect and reconnect all clients after the load steps")
	flag.Parse()
	if *readInterval < 0 || *readInterval > 0 && (*mixed == 0 || *readInterval > *mixed) {
		return fmt.Errorf("api-interval must be between 0 and the mixed duration")
	}
	if flag.NArg() != 0 || (*soak || *continuous) && *mixed == 0 || *mixed < 0 || *mixed > 24*time.Hour || *mixed > 0 && (*mixed < 10*time.Second || *mixed%time.Second != 0 || *telemetry == 0 || *commands == 0 || *api == 0) || *n < 1 || *n > 10000 || *seconds < 1 || *seconds > 60 || *telemetry < 0 || *telemetry > 10000 || *commands < 0 || *commands > 1000 || *api < 0 || *api > 1000 {
		return fmt.Errorf("invalid capacity options, see -help")
	}
	withBacklog := os.Getenv("CAPACITY_ARCHIVE") == "1"
	if withBacklog && *mixed < 120*time.Second {
		return errors.New("archive load requires at least 120s of mixed traffic")
	}
	if os.Getenv("IOT_E2E") != "1" || os.Getenv("POSTGRES_DSN") != "postgres://iot:e2e@postgres:5432/iot?sslmode=disable" {
		return fmt.Errorf("use scripts/test-capacity.sh with the disposable Compose database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), runTimeout(*mixed))
	startGuard(ctx)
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
	// Retire idle sockets well before the gateway's one-minute idle timeout.
	tr.IdleConnTimeout = time.Second
	f := fleet{readInterval: *readInterval, soak: *soak, broker: "tcp://emqx:1883", pg: pg, td: td, http: &http.Client{Timeout: 6 * time.Second, Transport: tr}}
	defer f.http.CloseIdleConnections()
	if err := f.deliveries.open(ctx, pg); err != nil {
		return err
	}
	defer f.deliveries.conn.Close()
	// Include recovered results even when a later ramp or verification fails.
	finishMQTT := sync.OnceFunc(func() {
		f.disconnect()
		fmt.Printf("mqtt_results connection_losses=%d ack_errors=%d ack_retries=%d\n", f.lost.Load(), f.failures.Load(), f.results.retries.Load())
	})
	defer finishMQTT()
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
	budget := mixedBudget{soak: *soak}
	if *mixed > 0 {
		runWindow := func(ctx context.Context, start time.Time, offset, seconds int) windowResult {
			return f.window(ctx, start, offset, seconds, *telemetry, *commands, *api)
		}
		run := func() error {
			fmt.Println("mixed_start")
			defer fmt.Println("mixed_end")
			return budget.run(ctx, *mixed, *continuous, runWindow)
		}
		if withBacklog {
			err = withArchive(ctx, pg, run)
		} else {
			err = run()
		}
		if err != nil {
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
		if err = f.reconnect(ctx, 32); err != nil {
			return err
		}
	}
	online := f.live()
	finishMQTT()
	if err := f.deliveryError(); err != nil {
		return err
	}
	if online != *n {
		return fmt.Errorf("unexpected device loss: online=%d/%d", online, *n)
	}
	if err := f.checkDeliveries(ctx); err != nil {
		return err
	}
	fmt.Printf("command_transport_retries=%d http_retries=%d\n", f.commandRetries.Load(), f.httpRetries.Load())
	fmt.Printf("verified online=%d duplicate_deliveries=%d\n", online, f.duplicates.Load())
	return budget.result()
}

// One sequence for all clients and windows. Count coverage only after validation.
func (f *fleet) nextReaderDevice() *meter {
	return f.meters[(f.readCursor.Add(1)-1)%uint64(len(f.meters))]
}

func (f *fleet) reads(ctx context.Context, clients, seconds int) (bool, error) {
	var wg sync.WaitGroup
	results := make([][]time.Duration, clients)
	failures := make([]error, clients)
	start := time.Now()
	end := start.Add(time.Duration(seconds) * time.Second)
	for i := range clients {
		wg.Go(func() {
			for time.Now().Before(end) && ctx.Err() == nil {
				m := f.nextReaderDevice()
				t := time.Now()
				if _, err := f.request(ctx, m, false); err != nil {
					failures[i] = err
					return
				}
				f.recordRead(m)
				results[i] = append(results[i], time.Since(t))
				if f.readInterval > 0 {
					// Do not turn a stall into a burst of catch-up reads.
					select {
					case <-ctx.Done():
						return
					case <-time.After(min(time.Until(t.Add(f.readInterval)), time.Until(end))):
					}
				}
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
			var outage *unavailable
			if !f.soak || !errors.As(failures[i], &outage) {
				return false, failures[i]
			}
			failed++
			if first == nil {
				first = failures[i]
			}
		}
	}
	fmt.Printf("status clients=%d successes_per_second=%.1f errors=%d\n", clients, float64(len(times))/time.Since(start).Seconds(), failed)
	fmt.Printf("status_unique_devices=%d total_devices=%d\n", f.uniqueReads.Load(), len(f.meters))
	latency := summarize(times)
	latency.report("status", clients)
	if len(times) == 0 {
		return false, fmt.Errorf("no status requests completed: %v", first)
	}
	return failed > 0 || latency.quantile(95) > 1000, ctx.Err()
}
