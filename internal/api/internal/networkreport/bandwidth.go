package networkreport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

type series struct {
	Labels map[string]string `json:"metric"`
	Values [][2]any          `json:"values"`
	Value  []any             `json:"value"`
}
type Series []series

// Root cgroups only. Exclude pod veth pairs, bridge and tunnel traffic.
// Collapse duplicate scrape targets before summing physical interfaces.
func (r *Report) Bandwidth(ctx context.Context, endpoint *url.URL, history bool) (Series, error) {
	u := *endpoint
	q := u.Query()
	selector := `id="/",node!="",interface=~"eth[0-9]+|en[a-zA-Z0-9]+|em[0-9]+|p[0-9]+p[0-9]+"`
	if r.Detail != "" {
		selector += ",node=" + strconv.Quote(r.Detail)
	}
	var expr []string
	add := func(key, query string) {
		expr = append(expr, fmt.Sprintf(`label_replace(max by (node,interface) (%s),"reading","%s","","")`, query, key))
	}
	start := r.Generated.Truncate(24 * time.Hour)
	month := time.Date(start.Year(), start.Month(), 1, 0, 0, 0, 0, time.UTC)
	for _, direction := range []string{"receive", "transmit"} {
		metric := "container_network_" + direction + "_bytes_total{" + selector + "}"
		key := "inbound_bps"
		if direction == "transmit" {
			key = "outbound_bps"
		}
		span := 120
		if history {
			span = max(span, r.Step)
		}
		add(key, fmt.Sprintf("rate(%s[%ds])*8", metric, span))
		if history {
			continue
		}
		add("stamp_"+key, "timestamp("+metric+")")
		if r.Detail == "" {
			continue
		}
		for period, from := range map[string]time.Time{"today": start, "month": month} {
			seconds := int(r.Generated.Sub(from).Seconds())
			if seconds < 60 {
				continue
			}
			// No extrapolated calendar totals unless a counter was already
			// available at the start of the period.
			add(period+"_"+direction, fmt.Sprintf("increase(%s[%ds]) and on (node,interface) (%s @ %d)", metric, seconds, metric, from.Unix()))
		}
		for _, counter := range []string{"errors", "packets_dropped"} {
			add(direction+"_"+counter, fmt.Sprintf("increase(container_network_%s_%s_total{%s}[%ds])", direction, counter, selector, int(r.Generated.Sub(r.Since).Seconds())))
		}
	}
	q.Set("query", strings.Join(expr, " or "))
	if history {
		u.Path = strings.TrimSuffix(u.Path, "/query") + "/query_range"
		q.Set("start", strconv.FormatInt(r.Start(r.Since).Add(time.Duration(r.Step)*time.Second).Unix(), 10))
		q.Set("end", strconv.FormatInt(r.Generated.Unix(), 10))
		q.Set("step", strconv.Itoa(r.Step))
	} else {
		q.Set("time", strconv.FormatInt(r.Generated.Unix(), 10))
	}
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var result struct {
		Status string `json:"status"`
		Data   struct {
			Result Series `json:"result"`
		} `json:"data"`
	}
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&result) != nil || result.Status != "success" {
		return nil, errors.New("interface metrics unavailable")
	}
	return result.Data.Result, nil
}

func (r *Report) Interfaces(rows Series) {
	type record struct {
		node, kind string
		at         int64
	}
	type reading struct {
		sum   float64
		count int
	}
	samples := map[record]reading{}
	names := map[string]map[string]bool{}
	stamps := map[string]time.Time{}
	for _, row := range rows {
		name, device, key := row.Labels["node"], row.Labels["interface"], row.Labels["reading"]
		if r.Find(name) == nil || device == "" {
			continue
		}
		add := func(at int64, val any) {
			raw, _ := val.(string)
			value, err := strconv.ParseFloat(raw, 64)
			if err != nil || !(value >= 0) || value > 1e20 {
				return
			}
			if strings.HasPrefix(key, "stamp_") {
				stamp := time.Unix(int64(value), 0).UTC()
				if stamps[name].IsZero() || stamp.Before(stamps[name]) {
					stamps[name] = stamp
				}
				return
			}
			if at == 0 && (key == "inbound_bps" || key == "outbound_bps") {
				if names[name] == nil {
					names[name] = map[string]bool{}
				}
				names[name][device] = true
			}
			k := record{name, key, at}
			v := samples[k]
			v.sum += value
			v.count++
			samples[k] = v
		}
		if len(row.Value) == 2 {
			add(0, row.Value[1])
		}
		for _, pt := range row.Values {
			stamp, _ := pt[0].(float64)
			add(int64(stamp)-int64(r.Step), pt[1])
		}
	}
	for _, n := range r.Nodes {
		var interfaces []string
		for name := range names[n.Name] {
			interfaces = append(interfaces, name)
		}
		slices.Sort(interfaces)
		n.Interface = strings.Join(interfaces, ", ")
		stamp := stamps[n.Name]
		fresh := !stamp.IsZero() && !stamp.After(r.Generated) && r.Generated.Sub(stamp) <= 3*time.Minute
		for _, key := range []string{"inbound_bps", "outbound_bps"} {
			v := samples[record{n.Name, key, 0}]
			if fresh {
				n.Metrics.Set(key, v.sum, v.count, stamp)
			}
			for i, b := range n.Series {
				at := r.Start(r.Since).Add(time.Duration(i*r.Step) * time.Second)
				v = samples[record{n.Name, key, at.Unix()}]
				end := at.Add(time.Duration(r.Step) * time.Second)
				if i == len(n.Series)-1 {
					if !fresh {
						continue
					}
					v = samples[record{n.Name, key, 0}]
					end = stamp
				}
				b.Metrics.Set(key, v.sum, v.count, end)
			}
		}
		if !fresh {
			continue
		}
		sum := func(metric string, keys ...string) {
			var total float64
			for _, key := range keys {
				v := samples[record{n.Name, key, 0}]
				if v.count == 0 || v.count != len(interfaces) {
					return
				}
				total += v.sum
			}
			n.Metrics.Set(metric, total, len(interfaces), stamp)
		}
		sum("today_rx_bytes", "today_receive")
		sum("today_tx_bytes", "today_transmit")
		sum("month_bytes", "month_receive", "month_transmit")
		sum("errors", "receive_errors", "transmit_errors")
		sum("drops", "receive_packets_dropped", "transmit_packets_dropped")
	}
}
