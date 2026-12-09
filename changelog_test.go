/*
 * Copyright 2024 ScopeDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package scopedb

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Dated blocks up to and including this version predate the structural rules and stay exempt;
// Unreleased and every newer dated block are checked.
var changelogHistoricalCutoff = [3]int{0, 6, 2}

var changelogSectionOrder = []string{"Breaking Changes", "New Features", "Bug Fixes", "Improvements"}

type changelogBlock struct {
	title        string
	subsections  []changelogSubsection
	breakingBody string
	body         string
	hasDashItem  bool
}

type changelogSubsection struct {
	title    string
	nonempty bool
}

func TestChangelogRepositoryTree(t *testing.T) {
	content, err := os.ReadFile("CHANGELOG.md")
	require.NoError(t, err)
	require.Empty(t, checkChangelog(string(content), "."))
}

func checkChangelog(content, root string) []string {
	var violations []string
	blocks := splitChangelogBlocks(content)
	if len(blocks) == 0 || blocks[0].title != "Unreleased" {
		first := ""
		if len(blocks) > 0 {
			first = blocks[0].title
		}
		violations = append(violations, "CHANGELOG.md: first `##` heading must be `## Unreleased`, found "+first)
	}
	unreleased := 0
	for _, block := range blocks {
		if block.title == "Unreleased" {
			unreleased++
		}
	}
	if unreleased != 1 {
		violations = append(violations, "CHANGELOG.md: `## Unreleased` must appear exactly once")
	}
	definitions := changelogReferenceDefinitions(content)
	for _, block := range blocks {
		if block.title == "Unreleased" || newerThanChangelogCutoff(block.title) {
			violations = append(violations, checkChangelogBlock(block, definitions)...)
		}
	}
	for _, block := range blocks {
		violations = append(violations, checkChangelogLinks(block.body, root, content, definitions)...)
	}
	return violations
}

func newerThanChangelogCutoff(title string) bool {
	version, ok := parseChangelogVersion(title)
	return ok && versionGreater(version, changelogHistoricalCutoff)
}

func parseChangelogVersion(title string) ([3]int, bool) {
	fields := strings.Fields(title)
	if len(fields) == 0 || !strings.HasPrefix(fields[0], "v") {
		return [3]int{}, false
	}
	parts := strings.Split(strings.TrimPrefix(fields[0], "v"), ".")
	if len(parts) != 3 {
		return [3]int{}, false
	}
	var version [3]int
	for i, part := range parts {
		if part == "" || strings.Trim(part, "0123456789") != "" {
			return [3]int{}, false
		}
		value, err := strconv.Atoi(part)
		if err != nil {
			return [3]int{}, false
		}
		version[i] = value
	}
	return version, true
}

func versionGreater(a, b [3]int) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return false
}

func checkChangelogBlock(block changelogBlock, definitions map[string]string) []string {
	var violations []string
	lastIndex := -1
	for _, sub := range block.subsections {
		index := -1
		for i, name := range changelogSectionOrder {
			if name == sub.title {
				index = i
			}
		}
		if index < 0 {
			violations = append(violations, "CHANGELOG.md: `## "+block.title+"` has unknown subsection `"+sub.title+"`")
			continue
		}
		if index <= lastIndex {
			violations = append(violations, "CHANGELOG.md: `## "+block.title+"` subsections out of order at `"+sub.title+"` (expected Breaking Changes, New Features, Bug Fixes, Improvements)")
		}
		lastIndex = index
	}
	hasBreaking := false
	for _, sub := range block.subsections {
		if !sub.nonempty {
			violations = append(violations, "CHANGELOG.md: `## "+block.title+"` subsection `"+sub.title+"` is empty")
		}
		if sub.title == "Breaking Changes" {
			hasBreaking = true
		}
	}
	if block.hasDashItem {
		violations = append(violations, "CHANGELOG.md: `## "+block.title+"` uses `-` list items; use `*` bullets")
	}
	if hasBreaking && !breakingBodyLinksMigration(block.breakingBody, definitions) {
		violations = append(violations, "CHANGELOG.md: `## "+block.title+"` Breaking Changes has no relative link to a migration guide under `docs/`")
	}
	return violations
}

func breakingBodyLinksMigration(body string, definitions map[string]string) bool {
	for _, dest := range changelogLinkDestinations(body, definitions) {
		if strings.HasPrefix(dest, "http://") || strings.HasPrefix(dest, "https://") || strings.HasPrefix(dest, "mailto:") {
			continue
		}
		path := strings.SplitN(dest, "#", 2)[0]
		rest, ok := strings.CutPrefix(path, "docs/")
		if ok && strings.HasPrefix(rest, "migration-") && strings.HasSuffix(rest, ".md") && !strings.Contains(rest, "/") {
			return true
		}
	}
	return false
}

func checkChangelogLinks(body, root, selfContent string, definitions map[string]string) []string {
	var violations []string
	for _, dest := range changelogLinkDestinations(body, definitions) {
		if dest == "" || strings.HasPrefix(dest, "http://") || strings.HasPrefix(dest, "https://") || strings.HasPrefix(dest, "mailto:") {
			continue
		}
		path, anchor, _ := strings.Cut(dest, "#")
		if path == "" {
			if anchor != "" && !changelogHeadingSlugs(selfContent)[anchor] {
				violations = append(violations, "CHANGELOG.md: link `#"+anchor+"` has no matching heading")
			}
			continue
		}
		cleaned := filepath.Clean(filepath.FromSlash(path))
		if filepath.IsAbs(cleaned) || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
			violations = append(violations, "CHANGELOG.md: broken relative link `"+dest+"`")
			continue
		}
		target := filepath.Join(root, filepath.FromSlash(path))
		info, err := os.Stat(target)
		if err != nil || info.IsDir() {
			violations = append(violations, "CHANGELOG.md: broken relative link `"+dest+"`")
			continue
		}
		if anchor != "" && strings.HasSuffix(path, ".md") {
			targetContent, readErr := os.ReadFile(target) // #nosec G304 -- target is a changelog-declared relative link resolved under the repository root for linting.
			if readErr != nil {
				violations = append(violations, "CHANGELOG.md: link `"+dest+"` target `"+path+"` cannot be read: "+readErr.Error())
			} else if !changelogHeadingSlugs(string(targetContent))[anchor] {
				violations = append(violations, "CHANGELOG.md: link `"+dest+"` has no matching heading in `"+path+"`")
			}
		}
	}
	return violations
}

func splitChangelogBlocks(content string) []changelogBlock {
	var blocks []changelogBlock
	for _, line := range visibleChangelogLines(content) {
		if strings.HasPrefix(line, "## ") {
			blocks = append(blocks, changelogBlock{title: strings.TrimSpace(line[3:])})
			continue
		}
		if len(blocks) == 0 {
			continue
		}
		block := &blocks[len(blocks)-1]
		block.body += line + "\n"
		if strings.HasPrefix(line, "### ") {
			block.subsections = append(block.subsections, changelogSubsection{title: strings.TrimSpace(line[4:])})
		} else {
			if strings.HasPrefix(line, "* ") {
				markChangelogNonempty(block)
			}
			if strings.HasPrefix(line, "- ") {
				markChangelogNonempty(block)
				block.hasDashItem = true
			}
			if len(block.subsections) > 0 && block.subsections[len(block.subsections)-1].title == "Breaking Changes" {
				block.breakingBody += line + "\n"
			}
		}
	}
	return blocks
}

func markChangelogNonempty(block *changelogBlock) {
	if len(block.subsections) > 0 {
		block.subsections[len(block.subsections)-1].nonempty = true
	}
}

func visibleChangelogLines(text string) []string {
	var lines []string
	var fenceChar byte
	fenceLen := 0
	for _, rawLine := range strings.Split(text, "\n") {
		line := strings.TrimSuffix(rawLine, "\r")
		if fenceChar == 0 {
			if ch, length, _ := changelogFenceRun(strings.TrimLeft(line, " \t")); ch != 0 && length >= 3 {
				fenceChar = ch
				fenceLen = length
				continue
			}
			lines = append(lines, line)
			continue
		}
		if ch, length, rest := changelogFenceRun(strings.TrimLeft(line, " \t")); ch == fenceChar && length >= fenceLen && strings.TrimSpace(rest) == "" {
			fenceChar = 0
			fenceLen = 0
		}
	}
	return lines
}

func changelogFenceRun(trimmed string) (byte, int, string) {
	if trimmed == "" {
		return 0, 0, ""
	}
	ch := trimmed[0]
	if ch != '`' && ch != '~' {
		return 0, 0, ""
	}
	length := 0
	for length < len(trimmed) && trimmed[length] == ch {
		length++
	}
	if length < 3 {
		return 0, 0, ""
	}
	return ch, length, trimmed[length:]
}

func changelogLinkDestinations(text string, definitions map[string]string) []string {
	var destinations []string
	for _, line := range visibleChangelogLines(text) {
		line = stripChangelogInlineCode(line)
		destinations = append(destinations, inlineChangelogDestinations(line)...)
		destinations = append(destinations, referenceChangelogDestinations(line, definitions)...)
	}
	return destinations
}

func changelogReferenceDefinitions(content string) map[string]string {
	definitions := map[string]string{}
	for _, line := range visibleChangelogLines(content) {
		line = stripChangelogInlineCode(line)
		trimmed := strings.TrimLeft(line, " \t")
		rest, ok := strings.CutPrefix(trimmed, "[")
		if !ok {
			continue
		}
		label, after, found := strings.Cut(rest, "]:")
		if !found {
			continue
		}
		fields := strings.Fields(after)
		if len(fields) > 0 {
			definitions[strings.ToLower(label)] = fields[0]
		}
	}
	return definitions
}

func stripChangelogInlineCode(line string) string {
	var out strings.Builder
	rest := line
	for {
		start := strings.IndexByte(rest, '`')
		if start < 0 {
			out.WriteString(rest)
			break
		}
		out.WriteString(rest[:start])
		run := 0
		for start+run < len(rest) && rest[start+run] == '`' {
			run++
		}
		marker := strings.Repeat("`", run)
		end := strings.Index(rest[start+run:], marker)
		if end < 0 {
			out.WriteString(rest[start+run:])
			break
		}
		rest = rest[start+run+end+run:]
	}
	return out.String()
}

func inlineChangelogDestinations(line string) []string {
	var destinations []string
	rest := line
	for {
		start := strings.Index(rest, "](")
		if start < 0 {
			break
		}
		rest = strings.TrimLeft(rest[start+2:], " \t")
		if strings.HasPrefix(rest, "<") {
			if end := strings.Index(rest, ">"); end >= 0 {
				destinations = append(destinations, rest[1:end])
				rest = rest[end+1:]
				continue
			}
			break
		}
		end := strings.IndexFunc(rest, func(r rune) bool { return r == ')' || r == ' ' || r == '\t' })
		if end < 0 {
			break
		}
		destinations = append(destinations, rest[:end])
		rest = rest[end:]
	}
	return destinations
}

func referenceChangelogDestinations(line string, definitions map[string]string) []string {
	var destinations []string
	rest := line
	for {
		start := strings.Index(rest, "][")
		if start < 0 {
			break
		}
		after := rest[start+2:]
		end := strings.Index(after, "]")
		if end < 0 {
			break
		}
		label := after[:end]
		if label == "" {
			if open := strings.LastIndex(rest[:start], "["); open >= 0 {
				label = rest[open+1 : start]
			}
		}
		if dest, ok := definitions[strings.ToLower(label)]; ok {
			destinations = append(destinations, dest)
		}
		rest = after[end+1:]
	}
	return destinations
}

func changelogHeadingSlugs(content string) map[string]bool {
	slugs := map[string]bool{}
	for _, line := range visibleChangelogLines(content) {
		hashes := 0
		for hashes < len(line) && line[hashes] == '#' {
			hashes++
		}
		if hashes >= 1 && hashes <= 6 && hashes < len(line) && (line[hashes] == ' ' || line[hashes] == '\t') {
			slugs[changelogSlug(strings.TrimSpace(line[hashes:]))] = true
		}
	}
	return slugs
}

func changelogSlug(heading string) string {
	var slug strings.Builder
	for _, r := range heading {
		switch {
		case r == '`':
		case r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_':
			slug.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			slug.WriteRune(r - 'A' + 'a')
		case r == ' ':
			slug.WriteByte('-')
		}
	}
	return slug.String()
}

func writeChangelogFixture(t *testing.T, changelog string, migrations map[string]string) string {
	t.Helper()
	root := t.TempDir()
	docs := filepath.Join(root, "docs")
	require.NoError(t, os.MkdirAll(docs, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, "CHANGELOG.md"), []byte(changelog), 0o600))
	for name, body := range migrations {
		if body == "" {
			body = "# Upgrade heading\n"
		}
		require.NoError(t, os.WriteFile(filepath.Join(docs, name), []byte(body), 0o600))
	}
	return root
}

func TestChangelogValidTreePasses(t *testing.T) {
	changelog := "# Changelog\n\n## Unreleased\n\n### Breaking Changes\n\n* Change the thing. See [Upgrade](docs/migration-0.12.md#upgrade-heading).\n\n### Bug Fixes\n\n* Fix the other thing.\n\n## v0.6.2 (2026-01-01)\n\n### Breaking Changes\n\n* Historical change predates the rule.\n"
	root := writeChangelogFixture(t, changelog, map[string]string{"migration-0.12.md": ""})
	require.Empty(t, checkChangelog(changelog, root))
}

func TestChangelogUnreleasedOrderViolation(t *testing.T) {
	changelog := "## Unreleased\n\n### Improvements\n\n* Something.\n\n### Bug Fixes\n\n* Something else.\n"
	root := writeChangelogFixture(t, changelog, nil)
	require.Contains(t, strings.Join(checkChangelog(changelog, root), "\n"), "out of order")
}

func TestChangelogNewerBlockStructureViolation(t *testing.T) {
	changelog := "## Unreleased\n\n## v0.12.0 (2026-02-01)\n\n### Improvements\n\n- Dash bullet.\n\n### Bug Fixes\n"
	root := writeChangelogFixture(t, changelog, nil)
	joined := strings.Join(checkChangelog(changelog, root), "\n")
	require.Contains(t, joined, "out of order")
	require.Contains(t, joined, "is empty")
	require.Contains(t, joined, "uses `-` list items")
}

func TestChangelogBrokenLinkAnchorAndFence(t *testing.T) {
	migration := "# Upgrade heading\n\n```go\n# not a heading\n```go\n# still fenced\n```\n"
	changelog := "## Unreleased\n\n### Bug Fixes\n\n* Sample `arr[0](x)` is not a link. See [missing](docs/migration-9.9.md), [fenced](docs/migration-0.12.md#still-fenced), and [bad](docs/migration-0.12.md#no-such-heading).\n"
	root := writeChangelogFixture(t, changelog, map[string]string{"migration-0.12.md": migration})
	joined := strings.Join(checkChangelog(changelog, root), "\n")
	require.Contains(t, joined, "broken relative link")
	require.Contains(t, joined, "no matching heading")
	require.Equal(t, 2, strings.Count(joined, "no matching heading"))
}

func TestChangelogBreakingMigrationLinkScope(t *testing.T) {
	otherSection := "## Unreleased\n\n### Breaking Changes\n\n* Change the thing.\n\n### New Features\n\n* See [Upgrade](docs/migration-0.12.md).\n"
	root := writeChangelogFixture(t, otherSection, map[string]string{"migration-0.12.md": ""})
	require.Contains(t, strings.Join(checkChangelog(otherSection, root), "\n"), "no relative link to a migration guide")

	external := "## Unreleased\n\n### Breaking Changes\n\n* Change the thing. See [guide](https://example.com/docs/migration-0.12.md).\n"
	root = writeChangelogFixture(t, external, nil)
	require.Contains(t, strings.Join(checkChangelog(external, root), "\n"), "no relative link to a migration guide")
}

func TestChangelogEndOfFileReferenceDefinitions(t *testing.T) {
	valid := "## Unreleased\n\n### Breaking Changes\n\n* Change the thing. See [Upgrade guide][migration-0.12].\n\n## v0.11.0 (2026-01-01)\n\n### Bug Fixes\n\n* Fix.\n\n[migration-0.12]: docs/migration-0.12.md#upgrade-heading\n"
	root := writeChangelogFixture(t, valid, map[string]string{"migration-0.12.md": ""})
	require.Empty(t, checkChangelog(valid, root))

	broken := "## Unreleased\n\n### Bug Fixes\n\n* See [missing guide][migration-9.9].\n\n## v0.11.0 (2026-01-01)\n\n### Bug Fixes\n\n* Fix.\n\n[migration-9.9]: docs/migration-9.9.md\n"
	root = writeChangelogFixture(t, broken, nil)
	require.Contains(t, strings.Join(checkChangelog(broken, root), "\n"), "broken relative link")
}

func TestChangelogTraversalLinkReported(t *testing.T) {
	changelog := "## Unreleased\n\n### Bug Fixes\n\n* See [outside](docs/../../CHANGELOG.md).\n"
	root := writeChangelogFixture(t, changelog, nil)
	require.Contains(t, strings.Join(checkChangelog(changelog, root), "\n"), "broken relative link")
}

func TestChangelogUnclosedBacktickKeepsRestOfLine(t *testing.T) {
	changelog := "## Unreleased\n\n### Bug Fixes\n\n* Sample `unclosed code and [missing](docs/migration-9.9.md).\n"
	root := writeChangelogFixture(t, changelog, nil)
	require.Contains(t, strings.Join(checkChangelog(changelog, root), "\n"), "broken relative link")
}

func TestChangelogMisplacedUnreleased(t *testing.T) {
	changelog := "## v0.12.0 (2026-01-01)\n\n### Bug Fixes\n\n* Fix.\n\n## Unreleased\n\n### Improvements\n\n* Something.\n\n### Bug Fixes\n\n* Something else.\n"
	root := writeChangelogFixture(t, changelog, nil)
	joined := strings.Join(checkChangelog(changelog, root), "\n")
	require.Contains(t, joined, "first `##` heading must be `## Unreleased`")
	require.Contains(t, joined, "out of order")
}
