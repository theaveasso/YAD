//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	prometheusAddress = "http://127.0.0.1:9090"
	dashboardStep     = 5 * time.Second
	newestTermLeaders = `count by (group) ((yad_raft_is_leader == 1) and on (pod, instance, group) (yad_raft_term == on (group) group_left max by (group) (yad_raft_term)))`
)

type samplesByTime map[int64]map[string]float64

func queryRange(t *testing.T, query string, start, end time.Time) samplesByTime {
	t.Helper()
	parameters := url.Values{
		"query": {query},
		"start": {strconv.FormatInt(start.Unix(), 10)},
		"end":   {strconv.FormatInt(end.Unix(), 10)},
		"step":  {strconv.Itoa(int(dashboardStep.Seconds()))},
	}
	response, err := http.Get(prometheusAddress + "/api/v1/query_range?" + parameters.Encode())
	if err != nil {
		t.Fatalf("Prometheus: %v", err)
	}
	defer response.Body.Close()
	var answer struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][2]any          `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil || answer.Status != "success" {
		t.Fatalf("Prometheus query %q: status %q, %v", query, answer.Status, err)
	}
	samples := samplesByTime{}
	for _, series := range answer.Data.Result {
		for _, point := range series.Values {
			timestamp := int64(point[0].(float64))
			value, _ := strconv.ParseFloat(point[1].(string), 64)
			if samples[timestamp] == nil {
				samples[timestamp] = map[string]float64{}
			}
			samples[timestamp][strings.TrimSpace(series.Metric["group"]+" "+series.Metric["pod"]+" "+series.Metric["instance"])] = value
		}
	}
	return samples
}

func sortedTimes(samples samplesByTime) []int64 {
	var times []int64
	for timestamp := range samples {
		times = append(times, timestamp)
	}
	sort.Slice(times, func(first, second int) bool { return times[first] < times[second] })
	return times
}

func waitForPrometheusToScrapeYAD(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		now := time.Now()
		if samples := queryRange(t, "yad_raft_term", now.Add(-dashboardStep), now); len(samples) > 0 {
			for _, pods := range samples {
				if len(pods) >= len(allPods(t)) {
					return
				}
			}
		}
		time.Sleep(dashboardStep)
	}
	t.Fatal("Prometheus did not scrape all YAD pods within 3 minutes")
}

func checkDashboard(t *testing.T, start, end time.Time) {
	t.Helper()
	time.Sleep(2 * dashboardStep)
	leaders := queryRange(t, "yad_raft_is_leader", start, end)
	terms := queryRange(t, "yad_raft_term", start, end)
	podTerms := queryRange(t, "max by (pod) (yad_raft_term)", start, end)
	newestLeaders := queryRange(t, newestTermLeaders, start, end)
	okRate := queryRange(t, `sum(rate(yad_requests_total{outcome="ok"}[30s]))`, start.Add(30*time.Second), end)

	expectedSteps := int(end.Sub(start) / dashboardStep)
	if len(leaders) < expectedSteps || len(terms) < expectedSteps {
		t.Errorf("Prometheus has YAD data for only %d of %d steps", min(len(leaders), len(terms)), expectedSteps)
	}
	if expectedRateSteps := expectedSteps - int(30*time.Second/dashboardStep); len(okRate) < expectedRateSteps {
		t.Errorf("Prometheus has a request rate for only %d of %d steps", len(okRate), expectedRateSteps)
	}

	raftGroups := []string{"controller"}
	for _, group := range dataGroups(t) {
		raftGroups = append(raftGroups, strconv.Itoa(group))
	}
	steps, stepsWithOneLeader, stepsWithSeveral, longestSeveral := 0, 0, 0, 0
	currentSeveral := map[string]int{}
	for _, timestamp := range sortedTimes(newestLeaders) {
		leadersPerGroup := map[string]int{}
		termOwners := map[string]string{}
		for process, isLeader := range leaders[timestamp] {
			if isLeader != 1 {
				continue
			}
			group, _, _ := strings.Cut(process, " ")
			leadersPerGroup[group]++
			term, known := terms[timestamp][process]
			ownerKey := fmt.Sprintf("%s/%v", group, term)
			if owner, taken := termOwners[ownerKey]; known && taken {
				t.Errorf("%s: %s and %s both lead term %v of group %s", time.Unix(timestamp, 0).Format("15:04:05"), owner, process, term, group)
			}
			termOwners[ownerKey] = process
		}
		for _, group := range raftGroups {
			count := newestLeaders[timestamp][group]
			steps++
			if count == 1 {
				stepsWithOneLeader++
			}
			if count > 1 {
				t.Errorf("%s: group %s has %v leaders in its newest term", time.Unix(timestamp, 0).Format("15:04:05"), group, count)
			}
			if leadersPerGroup[group] > 1 {
				stepsWithSeveral++
				currentSeveral[group]++
				longestSeveral = max(longestSeveral, currentSeveral[group])
			} else {
				currentSeveral[group] = 0
			}
		}
	}
	if stepsWithOneLeader*10 < steps*6 {
		t.Errorf("exactly one leader in the newest term at only %d of %d steps", stepsWithOneLeader, steps)
	}
	if longestSeveral > 1 {
		t.Errorf("the dashboard showed more than one leader of a group for %d steps in a row", longestSeveral)
	}

	highestTerm := map[string]float64{}
	for _, timestamp := range sortedTimes(podTerms) {
		for podName, term := range podTerms[timestamp] {
			if term < highestTerm[podName] {
				t.Errorf("%s: %s term went down from %v to %v", time.Unix(timestamp, 0).Format("15:04:05"), podName, highestTerm[podName], term)
			}
			highestTerm[podName] = math.Max(highestTerm[podName], term)
		}
	}

	lowestRate := math.Inf(1)
	for _, timestamp := range sortedTimes(okRate) {
		rate := okRate[timestamp][""]
		lowestRate = math.Min(lowestRate, rate)
		if rate <= 0 {
			t.Errorf("%s: no successful requests in the last 30 s", time.Unix(timestamp, 0).Format("15:04:05"))
		}
	}
	t.Logf("dashboard over %d group-steps of %v (groups %v): exactly one leader in the group's newest term %d (%s), several processes of one group flagged leader (different terms) %d, lowest ok-request rate %.1f/s",
		steps, dashboardStep, raftGroups, stepsWithOneLeader, percent(stepsWithOneLeader, steps), stepsWithSeveral, lowestRate)
}

func percent(part, whole int) string {
	if whole == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.0f%%", 100*float64(part)/float64(whole))
}
