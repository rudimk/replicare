package bundle

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// Redacted replaces every secret in the bundle.
const Redacted = "<redacted>"

// secretKey matches config keys whose value is a secret: passwords, secrets, tokens, keys
// and credentials, and every HTTP header (an OTLP exporter's headers are usually its
// credentials, whatever they are called).
var secretKey = regexp.MustCompile(`(?i)(pass(word|wd)?$|secret|token|credential|private|api_?key|^key$|auth|^headers$)`)

// envRef is one ${VAR} or ${VAR:-default} reference.
var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(:-[^}]*)?\}`)

// urlPassword is the password of a user:password@host in a connection string.
var urlPassword = regexp.MustCompile(`(://[^:/@\s]+):[^@\s]*@`)

// RedactConfig returns the config file with every secret replaced: the value of any key
// that names a secret (a ${VAR} reference keeps its name and loses its default), and the
// password in any connection string. Comments and layout are kept as far as YAML allows.
func RedactConfig(raw []byte) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse the config: %w", err)
	}
	redactNode(&doc, false)
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return nil, fmt.Errorf("write the config: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("write the config: %w", err)
	}
	return out.Bytes(), nil
}

func redactNode(n *yaml.Node, secret bool) {
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, c := range n.Content {
			redactNode(c, secret)
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, v := n.Content[i], n.Content[i+1]
			redactNode(v, secret || secretKey.MatchString(k.Value))
		}
	case yaml.ScalarNode:
		if secret {
			n.Value = redactSecret(n.Value)
			n.Style = yaml.DoubleQuotedStyle
			n.Tag = "!!str"
			return
		}
		n.Value = urlPassword.ReplaceAllString(n.Value, "$1:"+Redacted+"@")
	case yaml.AliasNode:
		// An alias repeats a node that is redacted where it is defined.
	}
}

// redactSecret keeps the names of the environment variables a secret comes from, which
// helps to see where it is set, and nothing else.
func redactSecret(v string) string {
	if v == "" {
		return ""
	}
	refs := envRef.FindAllStringSubmatch(v, -1)
	if len(refs) == 0 {
		return Redacted
	}
	names := make([]string, len(refs))
	for i, r := range refs {
		names[i] = "${" + r[1] + "}"
	}
	if strings.TrimSpace(envRef.ReplaceAllString(v, "")) == "" && !strings.Contains(v, ":-") {
		return strings.Join(names, "")
	}
	return strings.Join(names, "") + " " + Redacted
}

// Key values from the user's tables appear in a few texts replicare writes: the
// examples of keys that differ, and a database's error detail. Neither belongs in a
// bundle meant to be shared.
var (
	exampleKeys = regexp.MustCompile(`for example keys [^;\n]*`)
	pgKeyDetail = regexp.MustCompile(`(Key \([^)]*\))=\((.*?)\)( already exists| is not present| is still referenced| conflicts|\.|\s|$)`)
	mysqlEntry  = regexp.MustCompile(`(Duplicate entry )'[^']*'`)
)

// ScrubValues removes key values from a message.
func ScrubValues(s string) string {
	s = exampleKeys.ReplaceAllString(s, "for example keys "+Redacted)
	s = pgKeyDetail.ReplaceAllString(s, "$1=("+Redacted+")$3")
	return mysqlEntry.ReplaceAllString(s, "$1'"+Redacted+"'")
}
