package config

import (
	"encoding/json"
	"os"
)

type Peer struct {
	ID   string `json:"id"`
	Host string `json:"host"`
	Port int    `json:"port"`
}

type Config struct {
	ID   string `json:"id"`
	Host string `json:"host"`
	Port int    `json:"port"`

	Peers []Peer `json:"peers"`
}

func Load(path string) (*Config, error) {

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config

	err = json.Unmarshal(data, &cfg)
	if err != nil {
		return nil, err
	}

	return &cfg, nil
}
