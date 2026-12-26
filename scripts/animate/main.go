// Command animate turns a recording of a worker being killed into the animated
// picture in the README. See scripts/record-demo.sh.
//
// It reads one JSON object for each moment and writes an SVG. Each moment is a
// group that is shown for its share of the time; the picture needs no script.
package main

import (
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"os"
	"slices"
	"strings"
)

// moment is what PostgreSQL held at one time.
type moment struct {
	At      float64        `json:"at"` // seconds
	Waiting int            `json:"waiting"`
	Running map[string]int `json:"running"` // jobs, by worker
	Done    int            `json:"done"`
	Expired int            `json:"expired"`
	Killed  string         `json:"killed"` // the worker, once it is dead
}

const (
	speed = 4.0 // times faster than it happened
	hold  = 5.0 // seconds that the last picture stays
	width = 760
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "animate:", err)
		os.Exit(1)
	}
}

func run() error {
	var all []moment
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		var m moment
		if err := json.Unmarshal(in.Bytes(), &m); err != nil {
			return fmt.Errorf("line %d: %w", len(all)+1, err)
		}
		all = append(all, m)
	}
	if len(all) < 2 {
		return errors.Join(errors.New("the recording is empty"), in.Err())
	}
	var workers []string
	for _, m := range all {
		for w := range m.Running {
			if !slices.Contains(workers, w) {
				workers = append(workers, w)
			}
		}
	}
	slices.Sort(workers)
	last := all[len(all)-1]
	total := last.Waiting + last.Done
	start := all[0].At
	length := (last.At-start)/speed + hold

	fmt.Printf(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d 270" role="img" aria-label="%s">
<style>
text{font:14px ui-sans-serif,system-ui,sans-serif;fill:#1f2328}.dim{fill:#59636e}.big{font-size:17px;font-weight:600}
.f{visibility:hidden}
`, width, html.EscapeString(fmt.Sprintf("A recording: one of %d workers is killed, its jobs are picked up by the others, and all %d jobs finish.", len(workers), total)))
	for i, m := range all {
		from, to := (m.At-start)/speed/length*100, 100.0
		if i+1 < len(all) {
			to = (all[i+1].At - start) / speed / length * 100
		}
		// Steps instead of fading: visible from one moment to the next.
		fmt.Printf("#f%d{animation:k%d %.2fs step-end infinite}@keyframes k%d{0%%{visibility:%s}%.3f%%{visibility:visible}%.3f%%{visibility:%s}}\n",
			i, i, length, i, visible(i == 0), from, to, visible(i == len(all)-1))
	}
	// People who ask for less motion see only the result.
	fmt.Printf("@media (prefers-reduced-motion:reduce){.f{animation:none!important}#f%d{visibility:visible}}\n</style>\n", len(all)-1)
	fmt.Printf("<rect width=\"%d\" height=\"270\" rx=\"10\" fill=\"#f6f8fa\" stroke=\"#d1d9e0\"/>\n", width)
	for i, m := range all {
		fmt.Printf("<g class=\"f\" id=\"f%d\">%s</g>\n", i, draw(m, workers, total, start, i == len(all)-1))
	}
	fmt.Println("</svg>")
	return nil
}

func visible(yes bool) string {
	if yes {
		return "visible"
	}
	return "hidden"
}

func draw(m moment, workers []string, total int, start float64, final bool) string {
	var b strings.Builder
	text := func(x, y int, class, s string) {
		fmt.Fprintf(&b, `<text x="%d" y="%d" class="%s">%s</text>`, x, y, class, html.EscapeString(s))
	}
	stuck := m.Running[m.Killed]
	headline := cmp.Or(
		when(final, fmt.Sprintf("All %d accepted jobs finished. None were lost.", total)),
		when(m.Killed == "", fmt.Sprintf("%d workers are running jobs", len(workers))),
		when(stuck > 0, fmt.Sprintf("Worker killed. Its %d jobs wait for their leases to end.", stuck)),
		"The leases ended. Other workers run those jobs again.")
	text(24, 36, "big", headline)
	text(width-150, 36, "dim", fmt.Sprintf("%.0f s (%.0fx speed)", m.At-start, speed))
	gap := (width - 48 + 16) / len(workers)
	for i, w := range workers {
		x, dead := 24+i*gap, w == m.Killed && m.Killed != ""
		fill, line, label := "#ffffff", "#d1d9e0", fmt.Sprintf("%d running", m.Running[w])
		if dead {
			fill, line, label = "#ffebe9", "#cf222e", "killed"
		}
		fmt.Fprintf(&b, `<rect x="%d" y="56" width="%d" height="96" rx="8" fill="%s" stroke="%s"/>`, x, gap-16, fill, line)
		text(x+12, 80, "", fmt.Sprintf("Worker %d", i+1))
		text(x+12, 100, "dim", label)
		for j := range m.Running[w] {
			colour := "#0969da"
			if dead {
				colour = "#cf222e"
			}
			fmt.Fprintf(&b, `<rect x="%d" y="116" width="12" height="20" rx="3" fill="%s"/>`, x+12+j*16, colour)
		}
	}
	running := total - m.Waiting - m.Done
	x := 24.0
	for _, part := range []struct {
		n      int
		colour string
	}{{m.Done, "#1a7f37"}, {running, "#0969da"}, {m.Waiting, "#afb8c1"}} {
		w := float64(part.n) / float64(total) * (width - 48)
		fmt.Fprintf(&b, `<rect x="%.1f" y="176" width="%.1f" height="24" fill="%s"/>`, x, w, part.colour)
		x += w
	}
	text(24, 226, "", fmt.Sprintf("%d finished, %d running, %d waiting, of %d accepted", m.Done, running, m.Waiting, total))
	text(24, 250, "dim", fmt.Sprintf("%d jobs were taken back from the killed worker", m.Expired))
	return b.String()
}

func when(yes bool, s string) string {
	if yes {
		return s
	}
	return ""
}
