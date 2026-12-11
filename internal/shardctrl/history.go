package shardctrl

import (
	"bytes"
	"encoding/gob"
	"fmt"
)

const historyFormat = 1

type historySnapshot struct {
	Format  int
	Configs []Config
}

// EncodeHistory turns a config history (config 0 first) into the bytes a controller snapshot holds.
func EncodeHistory(history []Config) ([]byte, error) {
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(historySnapshot{Format: historyFormat, Configs: history}); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

// DecodeHistory reads EncodeHistory's bytes and checks that config i is number i.
func DecodeHistory(data []byte) ([]Config, error) {
	var snapshot historySnapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&snapshot); err != nil {
		return nil, fmt.Errorf("shardctrl: config history: %w", err)
	}
	if snapshot.Format != historyFormat {
		return nil, fmt.Errorf("shardctrl: config history format %d, this server reads %d", snapshot.Format, historyFormat)
	}
	if len(snapshot.Configs) == 0 {
		return nil, fmt.Errorf("shardctrl: config history is empty")
	}
	for position, config := range snapshot.Configs {
		if config.Num != position {
			return nil, fmt.Errorf("shardctrl: config history has config %d at position %d", config.Num, position)
		}
		if config.Groups == nil {
			snapshot.Configs[position].Groups = map[int][]string{}
		}
	}
	return snapshot.Configs, nil
}

// CheckHistory reports whether data is a config history this server can install.
func CheckHistory(data []byte) error {
	_, err := DecodeHistory(data)
	return err
}
