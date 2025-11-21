package functions

import "strings"
import "fmt"

var myName string

func SetMyName(n string) {
	myName = n
}

func ShouldSkip(msg string) bool {
	if strings.Contains(msg, "]["+myName+"]") &&
		strings.Contains(msg, ": ") {
		return true
	}
	return false
}

func IsASCII(s string) bool {
	for _, r := range s {
    fmt.Printf("%q -> %d\n", r, r)
    if r > 127 {
        return false
    }
}
	return true
}


