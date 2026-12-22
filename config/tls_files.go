package config

import (
	"crypto/tls"
	"fmt"
	"strings"
)

// TLSFiles names the mTLS files for a component, read from its *_TLS_*
// environment variables.
type TLSFiles struct {
	CertFile string `env:"CERT_FILE"`
	KeyFile  string `env:"KEY_FILE"`
	CAFile   string `env:"CA_FILE"`
	// ServerName overrides the name checked against the server's certificate.
	// Clients only; by default gRPC uses the host of the dialed address.
	ServerName string `env:"SERVER_NAME"`
}

// load builds the mTLS config. It returns nil when no files are set, meaning
// plaintext. Setting only some of them is an error, so a typo can't silently
// disable mTLS. prefix is only used in the error message.
func (f TLSFiles) load(prefix string, server bool) (*tls.Config, error) {
	var missing []string
	for _, file := range []struct{ name, value string }{
		{"CERT_FILE", f.CertFile},
		{"KEY_FILE", f.KeyFile},
		{"CA_FILE", f.CAFile},
	} {
		if file.value == "" {
			missing = append(missing, prefix+file.name)
		}
	}

	switch len(missing) {
	case 3:
		return nil, nil
	case 0:
	default:
		return nil, fmt.Errorf("mTLS needs %sCERT_FILE, %sKEY_FILE and %sCA_FILE together; missing %s",
			prefix, prefix, prefix, strings.Join(missing, ", "))
	}

	cfg := TLSConfig{
		CertFile: f.CertFile,
		KeyFile:  f.KeyFile,
		CAFile:   f.CAFile,
		Server:   server,
	}
	if !server {
		cfg.ServerAddress = f.ServerName
	}

	conf, err := SetupTLSConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("loading %s* files: %w", prefix, err)
	}
	return conf, nil
}
