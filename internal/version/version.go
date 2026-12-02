// Package version 承载构建期注入的版本信息。
package version

// 这两个变量由 -ldflags -X 在构建时覆盖。
var (
	Version = "dev"
	Commit  = "none"
	BuiltAt = "unknown"
)

// String 返回面板与 /health 上展示的版本串。
func String() string {
	if Commit == "none" || Commit == "" {
		return Version
	}
	if len(Commit) > 7 {
		Commit = Commit[:7]
	}
	return Version + "+" + Commit
}
