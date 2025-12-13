package bitcask

import (
	"encoding/json"
	"os"
	"path/filepath"
)

type Manifest struct {
	Active   int   `json: "active"`
	Segments []int `json: "segments"`
}

func WriteManifest(dir string, m *Manifest) error {
	tmpPath := filepath.Join(dir, "MANIFEST.tmp")
	finalPath := filepath.Join(dir, "MANIFEST")

	file, err := os.Create(tmpPath)
	if err != nil {
		return err
	}

	enc := json.NewEncoder(file)
	enc.SetIndent("", "  ")

	if err := enc.Encode(m); err != nil {
		file.Close()
		return err
	}

	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}

	if err := file.Close(); err != nil {
		return err
	}

	// atomic replacement of temp manifest to current
	return os.Rename(tmpPath, finalPath)
}

func ReadManifest(dir string) (*Manifest, error) {
	path := filepath.Join(dir, "MANIFEST")

	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			// first startup
			return &Manifest{}, nil
		}
	}

	defer file.Close()

	var m Manifest
	if err := json.NewDecoder(file).Decode(&m); err != nil {
		return nil, err
	}

	return &m, nil
}
