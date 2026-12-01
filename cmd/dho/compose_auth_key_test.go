package main

import (
	"fmt"
	"path"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type composeKeyService struct {
	Environment map[string]string `yaml:"environment"`
	Volumes     []yaml.Node       `yaml:"volumes"`
}

type composeKeyFile struct {
	Services map[string]composeKeyService `yaml:"services"`
	Volumes  map[string]yaml.Node         `yaml:"volumes"`
}

// keyVolume returns the named volume of the most specific mount over the
// directory of the file that env names (a nested mount shadows its parent), or
// "" when that mount is not a named volume or none covers the file.
func keyVolume(service composeKeyService, env string) (string, error) {
	file := service.Environment[env]
	if file == "" {
		return "", nil
	}
	dir := path.Dir(file)
	best, bestSource := "", ""
	for _, node := range service.Volumes {
		var source, target string
		switch node.Kind {
		case yaml.ScalarNode:
			parts := strings.Split(node.Value, ":")
			if len(parts) < 2 {
				continue
			}
			source, target = parts[0], parts[1]
		case yaml.MappingNode:
			var mount struct {
				Type   string `yaml:"type"`
				Source string `yaml:"source"`
				Target string `yaml:"target"`
			}
			if err := node.Decode(&mount); err != nil {
				return "", err
			}
			source, target = mount.Source, mount.Target
			if mount.Type != "" && mount.Type != "volume" {
				source = ""
			}
		default:
			return "", fmt.Errorf("volume entry of kind %d", node.Kind)
		}
		target = strings.TrimSuffix(target, "/")
		if (dir == target || strings.HasPrefix(dir, target+"/")) && len(target) > len(best) {
			best, bestSource = target, source
		}
	}
	return bestSource, nil
}

// volumeSource is the named source of a volume entry, "" for a bind or tmpfs.
func volumeSource(node yaml.Node) (string, error) {
	switch node.Kind {
	case yaml.ScalarNode:
		return strings.Split(node.Value, ":")[0], nil
	case yaml.MappingNode:
		var mount struct {
			Source string `yaml:"source"`
		}
		if err := node.Decode(&mount); err != nil {
			return "", err
		}
		return mount.Source, nil
	}
	return "", fmt.Errorf("volume entry of kind %d", node.Kind)
}

// authKeyVolumeFindings: auth-service's signing key comes from a named volume,
// and the stack has no envelope key: no envelope_keys volume and no
// GO_API_ENVELOPE_* env on any service (the envelope class is retired).
func authKeyVolumeFindings(text []byte) ([]string, error) {
	var file composeKeyFile
	if err := yaml.Unmarshal(text, &file); err != nil {
		return nil, err
	}
	auth, ok := file.Services["auth-service"]
	if !ok {
		return []string{"compose has no auth-service"}, nil
	}
	authVolume, err := keyVolume(auth, "AUTH_SIGNING_KEY_FILE")
	if err != nil {
		return nil, err
	}
	var findings []string
	if authVolume == "" {
		findings = append(findings, "auth-service: AUTH_SIGNING_KEY_FILE is not on a named volume")
	}
	if _, ok := file.Volumes["envelope_keys"]; ok {
		findings = append(findings, "compose declares the envelope_keys volume")
	}
	for name, service := range file.Services {
		for env := range service.Environment {
			if strings.HasPrefix(env, "GO_API_ENVELOPE_") {
				findings = append(findings, fmt.Sprintf("%s sets %s", name, env))
			}
		}
		for _, node := range service.Volumes {
			source, err := volumeSource(node)
			if err != nil {
				return nil, err
			}
			if source == "envelope_keys" {
				findings = append(findings, fmt.Sprintf("%s mounts the envelope_keys volume", name))
			}
		}
	}
	sort.Strings(findings)
	return findings, nil
}

func TestComposeHasNoEnvelopeKeyAndAuthServiceSignsFromANamedVolume(t *testing.T) {
	findings, err := authKeyVolumeFindings(readCompose(t, "compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, finding := range findings {
		t.Error(finding)
	}
	var file composeKeyFile
	if err := yaml.Unmarshal(readCompose(t, "compose.yml"), &file); err != nil {
		t.Fatal(err)
	}
	if authVolume, _ := keyVolume(file.Services["auth-service"], "AUTH_SIGNING_KEY_FILE"); authVolume == "" {
		t.Fatal("the guard resolved no auth-service signing volume: it compared nothing")
	}
}

func TestTheEnvelopeGuardRefusesAPlantedEnvelopeVolumeAndEnv(t *testing.T) {
	planted := []byte(`
volumes:
  envelope_keys: {}
services:
  go-api:
    environment:
      GO_API_ENVELOPE_PRIVATE_KEY_FILE: /run/envelope/private/envelope-private-key.pem
    volumes:
      - type: volume
        source: envelope_keys
        target: /run/envelope/private
  auth-service:
    environment:
      AUTH_SIGNING_KEY_FILE: /run/auth/signing/envelope-private-key.pem
    volumes:
      - auth_signing_keys:/run/auth/signing:ro
`)
	findings, err := authKeyVolumeFindings(planted)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"compose declares the envelope_keys volume",
		"go-api mounts the envelope_keys volume",
		"go-api sets GO_API_ENVELOPE_PRIVATE_KEY_FILE",
	}
	if strings.Join(findings, "|") != strings.Join(want, "|") {
		t.Fatalf("findings %v, want %v", findings, want)
	}
}

func TestTheEnvelopeGuardSeesAShortFormEnvelopeMount(t *testing.T) {
	planted := []byte(`
services:
  auth-service:
    environment:
      AUTH_SIGNING_KEY_FILE: /run/auth/signing/keys/envelope-private-key.pem
    volumes:
      - signing_keys:/run/auth/signing:ro
      - envelope_keys:/run/auth/signing/keys:ro
`)
	findings, err := authKeyVolumeFindings(planted)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 1 || !strings.Contains(findings[0], "envelope_keys") {
		t.Fatalf("findings %v, want one naming the envelope_keys mount", findings)
	}
}
