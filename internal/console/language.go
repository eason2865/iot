package console

import (
	"net/http"
	"strings"
)

func consoleLanguage(r *http.Request) string {
	if strings.HasPrefix(strings.ToLower(r.Header.Get("Accept-Language")), "en") {
		return "en"
	}
	return "zh-CN"
}

func localized(r *http.Request, zh, en string) string {
	if consoleLanguage(r) == "en" {
		return en
	}
	return zh
}
