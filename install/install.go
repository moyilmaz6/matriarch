package install

import (
	"bytes"
	"encoding/json"

	"github.com/moyilmaz6/matriarch/internal/controller"
)

// Render is what matriarch install prints for the config file's bytes: the config, the controller and its namespace-only permissions, as indented JSON.
func Render(config []byte) ([]byte, error) {
	objects, err := controller.Install(config)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetIndent("", "  ")
	if err := enc.Encode(objects); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}
