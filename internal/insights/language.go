package insights

type reportLanguage string

func (lang reportLanguage) text(zh, en string) string {
	if lang == "en" {
		return en
	}
	return zh
}
