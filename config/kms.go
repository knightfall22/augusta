package config

import (
	"fmt"

	"github.com/caarlos0/env/v11"
)

const kmsPrefix = "AUGUSTA_KMS_"

// KMS is the key management service's configuration, read from AUGUSTA_KMS_*
// environment variables.
type KMS struct {
	MongoURI string `env:"MONGO_URI,required,notEmpty"`
	MongoDB  string `env:"MONGO_DB" envDefault:"augusta-kms"`

	// HTTPAddr is the listen address of the key management API.
	HTTPAddr string `env:"HTTP_ADDR" envDefault:":8029"`
}

// LoadKMS reads and validates the KMS configuration.
func LoadKMS() (*KMS, error) {
	cfg, err := env.ParseAsWithOptions[KMS](env.Options{Prefix: kmsPrefix})
	if err != nil {
		return nil, fmt.Errorf("invalid KMS configuration: %w", err)
	}
	return &cfg, nil
}
