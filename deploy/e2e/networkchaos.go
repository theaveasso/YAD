//go:build e2e

package e2e

import "encoding/json"

type networkChaosList struct {
	Items []struct {
		Spec struct {
			Action string `json:"action"`
		} `json:"spec"`
		Status struct {
			Experiment struct {
				ContainerRecords []struct {
					Events []struct {
						Operation string `json:"operation"`
						Type      string `json:"type"`
					} `json:"events"`
				} `json:"containerRecords"`
			} `json:"experiment"`
		} `json:"status"`
	} `json:"items"`
}

func injectedPartitions(listJSON []byte) (int, error) {
	var list networkChaosList
	if err := json.Unmarshal(listJSON, &list); err != nil {
		return 0, err
	}
	count := 0
	for _, item := range list.Items {
		if item.Spec.Action != "partition" {
			continue
		}
		applied := false
		for _, record := range item.Status.Experiment.ContainerRecords {
			for _, event := range record.Events {
				if event.Operation == "Apply" && event.Type == "Succeeded" {
					applied = true
				}
			}
		}
		if applied {
			count++
		}
	}
	return count, nil
}
