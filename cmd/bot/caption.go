package main

import (
	"encoding/json"
	"strings"
	"unicode/utf16"
)

// maxCaptionUnits is Telegram's media caption limit. Telegram counts text
// length in UTF-16 code units.
const maxCaptionUnits = 1024

type captionInfo struct {
	ID           string            `json:"id"`
	Title        string            `json:"title"`
	Description  string            `json:"description"`
	ExtractorKey string            `json:"extractor_key"`
	Entries      []json.RawMessage `json:"entries"`
}

// captionFromMetadata returns the post's own text (Instagram/TikTok caption,
// tweet text, YouTube title and description, Reddit title, ...) from yt-dlp
// metadata, trimmed to Telegram's caption limit. Multi-item posts use the
// playlist's caption, falling back to the first entry's.
func captionFromMetadata(raw []byte) string {
	var info captionInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return ""
	}
	text := captionText(info)
	if text == "" && len(info.Entries) > 0 {
		var first captionInfo
		if json.Unmarshal(info.Entries[0], &first) == nil {
			text = captionText(first)
		}
	}
	return truncateCaption(text)
}

func captionText(info captionInfo) string {
	desc := cleanCaption(info.Description)
	title := cleanCaption(info.Title)
	if genericTitle(info, title) {
		title = ""
	}
	switch strings.ToLower(info.ExtractorKey) {
	case "instagram":
		// Instagram titles are always "Video by <user>" / "Post by <user>".
		return desc
	case "youtube":
		// YouTube titles are authored separately from the description.
		if title != "" && desc != "" && !strings.HasPrefix(desc, title) {
			return title + "\n\n" + desc
		}
	}
	if desc != "" {
		return desc
	}
	return title
}

// genericTitle detects yt-dlp's placeholder title ("<extractor> video #<id>")
// used when a site provides none.
func genericTitle(info captionInfo, title string) bool {
	if title == "" {
		return false
	}
	return (info.ID != "" && title == info.ID) || (info.ID != "" && strings.HasSuffix(title, " video #"+info.ID))
}

func cleanCaption(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	return strings.TrimSpace(s)
}

// truncateCaption cuts s to Telegram's caption limit on a rune boundary,
// ending it with an ellipsis when shortened.
func truncateCaption(s string) string {
	if len(utf16.Encode([]rune(s))) <= maxCaptionUnits {
		return s
	}
	units := 0
	for i, r := range s {
		n := utf16.RuneLen(r)
		if n < 1 {
			n = 1
		}
		// Reserve one unit for the ellipsis.
		if units+n > maxCaptionUnits-1 {
			return strings.TrimRight(s[:i], " \n\t") + "…"
		}
		units += n
	}
	return s
}
