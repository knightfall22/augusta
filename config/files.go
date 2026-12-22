package config

import (
	"os"
	"path/filepath"
)

// These paths point at the local PKI created by `make gencert` and are meant
// for tests and local development only. Deployments must configure TLS through
// environment variables instead; see TLSFromEnv.
var (
	CAFile         = configFile("ca.pem")
	ServerCertFile = configFile("server.pem")
	ServerKeyFile  = configFile("server-key.pem")
	ClientCertFile = configFile("client.pem")
	ClientKeyFile  = configFile("client-key.pem")
)

func configFile(filename string) string {
	if dir := os.Getenv("CONFIG_DIR"); dir != "" {
		return filepath.Join(dir, filename)
	}

	dir, err := os.UserHomeDir()
	if err != nil {
		panic(err)
	}

	return filepath.Join(dir, ".augusta", filename)
}
