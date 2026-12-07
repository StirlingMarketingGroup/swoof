package main

import (
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	mysql "github.com/StirlingMarketingGroup/cool-mysql"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/pkg/errors"
	"gopkg.in/yaml.v2"
)

type connection struct {
	User   string            `yaml:"user"`
	Pass   string            `yaml:"pass"`
	Host   string            `yaml:"host"`
	Schema string            `yaml:"schema"`
	Params map[string]string `yaml:"params"`

	SourceOnly bool `yaml:"source_only"`
	DestOnly   bool `yaml:"dest_only"`

	// Mask names the mask file of every run that reads from this connection.
	// It is not read when the entry is a destination.
	Mask string `yaml:"mask"`
}

// maskPath resolves the path a connection's mask key names.
// A path that starts with ~/ is read from the home folder.
// An absolute path is used as it is.
// Any other path is read from dir, the folder that holds the connections file.
func maskPath(dir, path string) (string, error) {
	if rest, ok := strings.CutPrefix(path, "~/"); ok {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		return filepath.Join(home, rest), nil
	}
	if filepath.IsAbs(path) {
		return path, nil
	}
	return filepath.Join(dir, path), nil
}

// getConnections returns our connection map that's
// parsed from the user's config dir,
// makes calls to swoof much shorter and much easier
// and even a little safer potentially
func getConnections(file string) (connections map[string]connection, err error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	// Strict, so a mistyped key or a name written twice is an error. A
	// dropped `mask` key would copy every real value with no sign that
	// anything was wrong.
	decoder := yaml.NewDecoder(f)
	decoder.SetStrict(true)
	if err := decoder.Decode(&connections); err != nil && err != io.EOF {
		// A type error quotes the value it could not read, and a `pass` line
		// with the wrong indent makes that value a password. Keep the line
		// number and drop the value.
		var typeErr *yaml.TypeError
		if errors.As(err, &typeErr) {
			for i, problem := range typeErr.Errors {
				if line, _, found := strings.Cut(problem, "cannot unmarshal"); found {
					typeErr.Errors[i] = line + "not a connection entry"
				}
			}
		}
		return nil, err
	}
	// Decode reads one YAML document. The entries in a second one would not apply.
	if err := decoder.Decode(new(any)); err == nil {
		return nil, errors.New("the file holds more than one YAML document")
	} else if err != io.EOF {
		return nil, err
	}

	return connections, nil
}

// connectionToDSN converts our own connection structs to the
// official mysql's own connection struct, formatted for our use case
func connectionToDSN(c connection) string {
	d := mysqldriver.NewConfig()
	d.User = c.User
	d.Passwd = c.Pass
	d.Net = "tcp"
	d.Addr = c.Host
	d.DBName = c.Schema

	dsn := d.FormatDSN()
	i := 0
	for k, v := range c.Params {
		if i == 0 {
			dsn += "?"
		} else {
			dsn += "&"
		}
		dsn += url.QueryEscape(k) + "=" + url.QueryEscape(v)
		i++
	}

	return dsn
}

// checkIfInSource is a wrapper function that checks if the
// the table for a given connection exists and panics if
// if there is no table in that connection
func checkIfInSource(s *mysql.Database, t string) {
	if ok, err := s.Exists("show tables like'"+t+"'", 0); err != nil {
		panic(err)
	} else if !ok {
		panic(errors.Errorf("table %q does not exist on the source connection", t))
	}
}
