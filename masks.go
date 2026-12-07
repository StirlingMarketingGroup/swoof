package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	mysql "github.com/StirlingMarketingGroup/cool-mysql"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gopkg.in/yaml.v2"
)

// columnMasks maps a table to its masked columns, and each masked column to
// the SQL expression the row select reads in its place. The expression runs on
// the source, so the column's real value never leaves it.
type columnMasks map[string]map[string]string

// getColumnMasks reads the mask file and checks it against the source. A mask
// that does not apply would copy the real value, so every entry that could not
// apply is an error.
func getColumnMasks(file string, src *mysql.Database) (columnMasks, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	// Strict, so a table or a column named twice is an error instead of the last one winning.
	decoder := yaml.NewDecoder(f)
	decoder.SetStrict(true)
	var masks columnMasks
	if err := decoder.Decode(&masks); err != nil && err != io.EOF {
		return nil, err
	}
	if len(masks) == 0 {
		return nil, errors.New("the file names no tables")
	}
	// Decode reads one YAML document. The masks in a second one would not apply.
	if err := decoder.Decode(new(any)); err == nil {
		return nil, errors.New("the file holds more than one YAML document")
	} else if err != io.EOF {
		return nil, err
	}

	var rows []struct {
		TableName            string `mysql:"RunTableName"`
		ColumnName           string `mysql:"COLUMN_NAME"`
		GenerationExpression string `mysql:"GENERATION_EXPRESSION"`
	}
	// Every table's columns are read, and the names are compared here in Go,
	// where the comparison is exact. A comparison with a query parameter
	// ignores letter case. The table's name comes from TABLES and the
	// column's from columns, which is where the run reads each of them.
	// It selects * because GENERATION_EXPRESSION does not exist on every server.
	err = src.Select(&rows, "select`TABLES`.`TABLE_NAME`as`RunTableName`,`columns`.*"+
		"from`information_schema`.`TABLES`"+
		"join`information_schema`.`columns`"+
		"on`columns`.`TABLE_SCHEMA`=`TABLES`.`TABLE_SCHEMA`"+
		"and`columns`.`TABLE_NAME`=`TABLES`.`TABLE_NAME`"+
		"where`TABLES`.`TABLE_SCHEMA`=database()"+
		"and`TABLES`.`TABLE_TYPE`='BASE TABLE'", 0)
	if err != nil {
		return nil, err
	}

	// The source's columns by table. True marks a generated column.
	sourceColumns := make(map[string]map[string]bool)
	for _, row := range rows {
		if sourceColumns[row.TableName] == nil {
			sourceColumns[row.TableName] = make(map[string]bool)
		}
		sourceColumns[row.TableName][row.ColumnName] = len(row.GenerationExpression) != 0
	}

	var problems []string
	for table, columns := range masks {
		if sourceColumns[table] == nil {
			problems = append(problems, fmt.Sprintf("table %q does not exist on the source connection", table))
			continue
		}
		if len(columns) == 0 {
			problems = append(problems, fmt.Sprintf("table %q names no columns", table))
		}
		for column, expression := range columns {
			isGenerated, ok := sourceColumns[table][column]
			if !ok {
				problems = append(problems, fmt.Sprintf("column %q does not exist on table %q", column, table))
				continue
			}
			if isGenerated {
				problems = append(problems, fmt.Sprintf("column %q on table %q is a generated column", column, table))
			}
			if strings.TrimSpace(expression) == "" {
				problems = append(problems, fmt.Sprintf("column %q on table %q has no expression", column, table))
			}
		}
	}
	slices.Sort(problems)
	if len(problems) != 0 {
		return nil, errors.New(strings.Join(problems, "; "))
	}
	return masks, nil
}

// redact returns the error of a failed row count or row select, ready to
// print. In a run with masks, a MySQL error keeps its number and loses its
// message, because the server's message can quote a row's real value. That
// holds for every table: a -w clause can read a masked column of another one.
func (m columnMasks) redact(err error) error {
	var mysqlErr *mysqldriver.MySQLError
	if len(m) != 0 && errors.As(err, &mysqlErr) {
		return &mysqldriver.MySQLError{Number: mysqlErr.Number, SQLState: mysqlErr.SQLState, Message: "message withheld, it can quote a masked value; -v prints the select"}
	}
	return err
}
