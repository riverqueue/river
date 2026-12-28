package testutil

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// See docs on PanicTB.
type panicTB struct{}

// PanicTB is an implementation for testing.TB that panics when an error is
// logged or FailNow is called. This is useful to inject into test helpers in
// example tests where no *testing.T is available.
//
// If env is set with `RIVER_DEBUG=true`, output is logged to os.Stderr (Stderr
// instead of Stdout to not interfere with example test output).
//
// Doesn't fully implement testing.TB. Functions where it's used should take the
// more streamlined TestingTB instead.
func PanicTB() *panicTB {
	return &panicTB{}
}

func (tb *panicTB) Errorf(format string, args ...any) {
	panic(fmt.Sprintf(format, args...))
}

func (tb *panicTB) FailNow() {
	panic("FailNow invoked")
}

func (tb *panicTB) Helper() {}

func (tb *panicTB) Log(args ...any) {
	logOut := tb.maybeDebugOut()
	if logOut != nil {
		fmt.Fprintln(logOut, args...)
	}
}

func (tb *panicTB) Logf(format string, args ...any) {
	logOut := tb.maybeDebugOut()
	if logOut != nil {
		fmt.Fprintf(logOut, format+"\n", args...)
	}
}

func (tb *panicTB) Name() string { return "panicTB" }

func (tb *panicTB) maybeDebugOut() io.Writer {
	if os.Getenv("RIVER_DEBUG") == "1" || os.Getenv("RIVER_DEBUG") == "true" {
		// Send output to stderr so it doesn't interfere with example tests.
		return os.Stderr
	}

	return nil
}

// MockT mocks TestingTB. It's used to let us verify our test helpers.
type MockT struct {
	Failed    bool
	logOutput bytes.Buffer
	tb        TestingTB
}

// NewMockT initializes a new MockT. It takes another TestingTB which is usually
// something like a *testing.T and where logs are emitted to along with being
// internalized and retrievable on LogOutput.
func NewMockT(tb TestingTB) *MockT {
	tb.Helper()
	return &MockT{tb: tb}
}

func (t *MockT) Errorf(format string, args ...any) {
	// Errorf is equivalent to Log + Fail
	fmt.Fprintf(&t.logOutput, format, args...)
	t.logOutput.WriteString("\n")
	t.Failed = true
}

func (t *MockT) FailNow() {
	t.Failed = true
}

func (t *MockT) Helper() {}

func (t *MockT) Log(args ...any) {
	t.tb.Log(args...)

	fmt.Fprint(&t.logOutput, args...)
	t.logOutput.WriteString("\n")
}

func (t *MockT) Logf(format string, args ...any) {
	t.tb.Logf(format, args...)

	fmt.Fprintf(&t.logOutput, format, args...)
	t.logOutput.WriteString("\n")
}

func (t *MockT) LogOutput() string {
	return t.logOutput.String()
}

func (t *MockT) Name() string { return "MockT" }

// TestingTB is an interface wrapper around *testing.T that's implemented by all
// of *testing.T, *testing.F, and *testing.B.
//
// It's used internally to verify that River's test assertions are working as
// expected.
type TestingTB interface {
	Errorf(format string, args ...any)
	FailNow()
	Helper()
	Log(args ...any)
	Logf(format string, args ...any)
	Name() string
}

var sqliteTestDir = sync.OnceValues(func() (string, error) { //nolint:gochecknoglobals
	return os.MkdirTemp("", "river-sqlite-*")
})

// SQLiteTestDir is shared by the SQLite test pools and the driver's schema
// helpers. Each test process needs its own directory because schema names
// have second precision and startup cleanup removes older schemas. TestMain
// removes the directory after all pools have closed.
func SQLiteTestDir() (string, error) {
	return sqliteTestDir()
}

// WaitTimeout returns a duration broadly appropriate for waiting on an expected
// event in a test, and which is used for `TestSignal.WaitOrTimeout` in
// testsignal and `WaitOrTimeout` in riversharedtest. Its main purpose is to
// allow a little extra leeway in GitHub Actions where we occasionally seem to
// observe subpar performance which leads to timeouts and test intermittency,
// while still keeping a tight a timeout for local test runs where this is never
// a problem.
//
// It lives here instead of riversharedtest so that testsignal, which is
// compiled into production binaries, can use it without importing
// riversharedtest and its heavier test-only dependencies.
func WaitTimeout() time.Duration {
	if os.Getenv("GITHUB_ACTIONS") == "true" {
		return 10 * time.Second
	}

	return 3 * time.Second
}
