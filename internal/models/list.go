// Copyright 2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package models

import (
	"fmt"
	"strings"
)

// listSeparator separates the elements of a list given as one value.
const listSeparator = ","

// SplitList splits a comma-separated list and trims each element. A blank list is nil;
// empty elements are kept for ParseList to reject.
func SplitList(list string) []string {
	if strings.TrimSpace(list) == "" {
		return nil
	}

	elements := strings.Split(list, listSeparator)
	for i, e := range elements {
		elements[i] = strings.TrimSpace(e)
	}

	return elements
}

// ParseList splits a comma-separated list like SplitList. An empty list is nil. A list
// that is only white space, or that holds an empty element, is an error: it would
// otherwise change what a command works on, as an empty set name, for example, means
// no set filter at all. name is the name of the setting, for the error.
func ParseList(name, list string) ([]string, error) {
	if list != "" && strings.TrimSpace(list) == "" {
		return nil, fmt.Errorf("%s must not be blank", name)
	}

	elements := SplitList(list)
	for i, e := range elements {
		if e == "" {
			return nil, errEmptyElement(name, i)
		}
	}

	return elements, nil
}

// JoinList returns a comma-separated list with the white space around its elements
// removed, the form in which a list is passed on.
func JoinList(list string) string {
	return strings.Join(SplitList(list), listSeparator)
}

// ValidateListElements checks the elements of a list given as a sequence, such as a
// list in a configuration file, before they are joined into one comma-separated value:
// an element must not be empty and must not hold a comma, which would split it into
// two. name is the name of the setting, for the error.
func ValidateListElements(name string, elements []string) error {
	for i, e := range elements {
		switch {
		case strings.TrimSpace(e) == "":
			return errEmptyElement(name, i)
		case strings.Contains(e, listSeparator):
			return fmt.Errorf("%s element at position %d must not contain %q", name, i+1, listSeparator)
		}
	}

	return nil
}

// errEmptyElement returns the error for the empty element at index i of the list name.
func errEmptyElement(name string, i int) error {
	return fmt.Errorf("%s must not contain an empty element, got one at position %d", name, i+1)
}
